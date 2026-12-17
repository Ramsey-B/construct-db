package lakecontract

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/lakerecords"
)

func TestLakeCleanupMetadataContract(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_SELECTION") != "1" {
		t.Skip("explicit cleanup metadata preflight")
	}
	warehouse, _, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "one", `{"value":1}`))
	state := batchState(t, warehouse)
	db, err := recordOpener(warehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT * FROM iceberg_metadata(?) LIMIT 0`, state.path)
	if err != nil {
		t.Fatal(err)
	}
	cols, err := rows.Columns()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Log("metadata columns", cols)
	rows, err = db.Query(`SELECT function_name,parameters::VARCHAR FROM duckdb_functions() WHERE function_name IN ('iceberg_metadata','iceberg_snapshots')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, params string
		if err = rows.Scan(&name, &params); err != nil {
			t.Fatal(err)
		}
		t.Log(name, params)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestLakeCleanupSelection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_SELECTION") != "1" {
		t.Skip("explicit cleanup selection qualification")
	}
	ctx := context.Background()
	warehouse, _, a, c, _ := scopedFixture(t, 0)
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
	cut, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	before := batchState(t, warehouse)
	heldRows := compactRows(t, warehouse, before)
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	if _, err = a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data", SpecID: 0, Bucket: 0}); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.MaintenanceStep(ctx, cmd); !worked || e != nil {
		t.Fatal(worked, e)
	}
	after := batchState(t, warehouse)
	if before.snapshot == after.snapshot {
		t.Fatal("fixture did not rewrite files")
	}
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var drop, whilePinned []int64
	rows, err := db.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?)`, after.path)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if id != after.snapshot {
			drop = append(drop, id)
			if id != before.snapshot {
				whilePinned = append(whilePinned, id)
			}
		}
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatal(err)
	}
	options := lakerecords.RetentionOptions{ProtectMutations: true}
	reservation, err := a.ReserveRetention(ctx, c, 0, options)
	if err != nil {
		t.Fatal(err)
	}
	load := lakeQueryLoader(t, warehouse)
	if got, e := a.PlanRetention(ctx, reservation, load, drop); !errors.Is(e, lakerecords.ErrConflict) || got.Digest != "" {
		t.Fatal("held snapshot selected", got, e)
	}
	guardedLoad := func(ctx context.Context, name string) (lakerecords.TableSnapshot, error) {
		if e := a.ReleaseRetention(ctx, reservation); !errors.Is(e, lakerecords.ErrBackpressure) {
			t.Fatal("active inspection lost reservation", e)
		}
		return load(ctx, name)
	}
	protected, err := a.PlanRetention(ctx, reservation, guardedLoad, whilePinned)
	if err != nil || len(protected.CandidateFiles) != 0 {
		t.Fatal("protected files selected", protected, err)
	}
	if err = r.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if _, err = a.PlanRetention(ctx, reservation, load, drop); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatal("frozen exclusions changed after pin release", err)
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	reservation, err = a.ReserveRetention(ctx, c, reservation.Generation, options)
	if err != nil {
		t.Fatal(err)
	}
	selection, err := a.PlanRetention(ctx, reservation, guardedLoad, drop)
	if err != nil || len(selection.CandidateFiles) == 0 || len(selection.Digest) != 64 {
		t.Fatal("missing obsolete files", selection, err)
	}
	replay, err := a.PlanRetention(ctx, reservation, load, drop)
	if err != nil || !reflect.DeepEqual(selection, replay) {
		t.Fatal("selection changed on retry", err)
	}
	live := manifestLiveFiles(t, warehouse, after)
	for _, file := range selection.CandidateFiles {
		if _, found := live[file]; found {
			t.Fatal("current file selected", file)
		}
	}
	calls := 0
	changed := func(ctx context.Context, name string) (lakerecords.TableSnapshot, error) {
		s, e := load(ctx, name)
		calls++
		if calls > 1 {
			s.MetadataLocation += "-changed"
		}
		return s, e
	}
	if got, e := a.PlanRetention(ctx, reservation, changed, drop); !errors.Is(e, lakerecords.ErrConflict) || got.Digest != "" {
		t.Fatal("changed catalog accepted", got, e)
	}
	if got, e := a.PlanRetention(ctx, reservation, load, []int64{after.snapshot}); e == nil || got.Digest != "" {
		t.Fatal("current snapshot selected")
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	if got, e := a.PlanRetention(ctx, reservation, load, drop); !errors.Is(e, lakerecords.ErrConflict) || got.Digest != "" {
		t.Fatal("released generation reused", got, e)
	}
	// Nothing was deleted or expired: the old published cut is still readable.
	assertCompactRows(t, warehouse, before, heldRows)
	t.Logf("CLEANUP_SELECTION_RESULT warehouse=%s candidates=%d retained=%d snapshots=%d digest=%s held_files_excluded=true release_interlock=true catalog_change_refused=true physical_deletions=0", warehouse, len(selection.CandidateFiles), selection.RetainedFiles, len(drop), selection.Digest)
}
