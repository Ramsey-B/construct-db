package lakecontract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeBulkImportRestartAndLazyAdmission(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose integration only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, control, store, _, collection := queueFixture(t)
	store = withBulkRegistrar(t, store, warehouse)
	admission, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = admission.Init(ctx); err != nil {
		t.Fatal(err)
	}
	planDir := filepath.Join(t.TempDir(), "plan")
	source := func(ctx context.Context, yield func(lakerecords.BulkInput) error) error {
		rows := []lakerecords.BulkInput{
			{RecordID: "device-a", Revision: 1, OperationID: "initial-a", Raw: []byte(`{"name":"alpha","owners":[{"id":"user-a"}]}`)},
			{RecordID: "device-b", Revision: 1, OperationID: "initial-b", Raw: []byte(`{"name":"beta","enabled":true}`)},
			{RecordID: "device-a", Revision: 2, OperationID: "replace-a", Raw: []byte(`{"name":"alpha","owners":[{"id":"user-a"},{"id":"user-b"}]}`)},
			{RecordID: "device-c", Revision: 4, OperationID: "deleted-c", Deleted: true},
		}
		for _, row := range rows {
			if err := yield(row); err != nil {
				return err
			}
		}
		return nil
	}
	plan, err := lakerecords.PrepareBulkImport(ctx, planDir, collection, source, lakerecords.BulkPlanOptions{Partitions: 4, Workers: 2})
	if err != nil || plan.LiveRows != 3 || plan.SupersededRows != 1 {
		t.Fatalf("prepare plan: %+v %v", plan, err)
	}
	result, err := admission.PublishBulkPlan(ctx, "initial-load-v1", planDir)
	if err != nil || result.Rows != 3 || result.Segments < 1 || result.PublishedCommits != 1 || result.VerifiedDataFiles != result.Segments || result.Reconciled {
		t.Fatalf("publish: %+v %v", result, err)
	}
	assertRecordIdentitySource(t, control, warehouse, result.SnapshotID)
	got, err := store.Get(ctx, jsonprofile.RecordKey{Collection: collection, RecordID: "device-a"})
	if err != nil || got.Revision != 2 || got.OperationID != "replace-a" || !bytes.Equal(got.Raw, []byte(`{"name":"alpha","owners":[{"id":"user-a"},{"id":"user-b"}]}`)) {
		t.Fatalf("published head: %+v %v", got, err)
	}
	if _, err = store.Get(ctx, jsonprofile.RecordKey{Collection: collection, RecordID: "device-c"}); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatalf("bulk tombstone visible: %v", err)
	}
	var heads int
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.heads WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)`, warehouse, "initial-load-v1").Scan(&heads); err != nil || heads != 0 {
		t.Fatalf("bulk import backfilled %d PostgreSQL heads: %v", heads, err)
	}
	var checkpointSnapshots int
	if err = control.QueryRowContext(ctx, `SELECT count(DISTINCT snapshot_id) FROM lake_admission.bulk_import_segments WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2) AND state='published'`, warehouse, "initial-load-v1").Scan(&checkpointSnapshots); err != nil || checkpointSnapshots != 1 {
		t.Fatalf("direct registration used %d checkpoint snapshots: %v", checkpointSnapshots, err)
	}
	for _, table := range []string{"schema_work", "projection_artifact_work", "field_value_work"} {
		var scheduled int
		query := `SELECT count(*) FROM lake_admission.` + table + ` WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)`
		if err = control.QueryRowContext(ctx, query, warehouse, "initial-load-v1").Scan(&scheduled); err != nil || scheduled != 1 {
			t.Fatalf("bulk import did not schedule %s exactly once: %d %v", table, scheduled, err)
		}
	}

	// Emulate death after the Iceberg commit but before the control-plane state
	// transition. A new admission instance must reconcile the exact existing
	// image and must not append another copy.
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.bulk_imports SET state='publishing',snapshot_id=0 WHERE namespace=$1 AND import_id=$2`, warehouse, "initial-load-v1"); err != nil {
		t.Fatal(err)
	}
	// A commit group's checkpoints move atomically. Reopen the complete final
	// snapshot group to model death after its Iceberg commit and before that
	// PostgreSQL transaction, rather than manufacturing a partial checkpoint.
	if _, err = control.ExecContext(ctx, `WITH target AS (
 SELECT snapshot_id FROM lake_admission.bulk_import_segments
 WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)
 ORDER BY path DESC LIMIT 1)
 UPDATE lake_admission.bulk_import_segments SET state='publishing',snapshot_id=0
 WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)
 AND snapshot_id=(SELECT snapshot_id FROM target)`, warehouse, "initial-load-v1"); err != nil {
		t.Fatal(err)
	}
	blockedKey := jsonprofile.RecordKey{Collection: collection, RecordID: "blocked-during-reconcile"}
	blocked := lakerecords.Write{Key: blockedKey, Raw: []byte(`{"blocked":true}`)}
	blocked.OperationID = issueOperation(t, admission, blockedKey)
	if _, err = admission.Submit(ctx, []lakerecords.Write{blocked}); !errors.Is(err, lakerecords.ErrBulkImportActive) {
		t.Fatalf("ordinary write crossed bulk fence: %v", err)
	}
	fresh, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := fresh.PublishBulkPlan(ctx, "initial-load-v1", planDir)
	if err != nil || !retry.Reconciled || retry.ReconciledSegments != result.Segments {
		t.Fatalf("restart reconciliation: %+v %v", retry, err)
	}
	assertRecordIdentitySource(t, control, warehouse, retry.SnapshotID)
	var partitions, routes int
	if err = control.QueryRowContext(ctx, `SELECT b.head_partitions,
 (SELECT count(*) FROM lake_admission.bulk_import_segments s WHERE s.namespace=b.namespace AND s.scope=b.scope AND s.native_path<>'')
 FROM lake_admission.bulk_imports b WHERE namespace=$1 AND import_id=$2`, warehouse, "initial-load-v1").Scan(&partitions, &routes); err != nil ||
		partitions != plan.Partitions || routes != result.Segments {
		t.Fatalf("recovered routing proof: partitions=%d files=%d err=%v", partitions, routes, err)
	}
	physical, err := store.Get(ctx, jsonprofile.RecordKey{Collection: collection, RecordID: "device-b"})
	if err != nil || physical.Revision != 1 {
		t.Fatalf("reconciled data: %+v %v", physical, err)
	}
	if _, err = fresh.PublishBulkPlan(ctx, "different-import", planDir); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatalf("different import identity accepted: %v", err)
	}

	// The first ordinary write to an imported ID seeds only that head at revision
	// two, so admission assigns revision three. An unrelated new ID still starts
	// at revision one. No collection-wide PostgreSQL backfill occurs.
	keyA := jsonprofile.RecordKey{Collection: collection, RecordID: "device-a"}
	keyD := jsonprofile.RecordKey{Collection: collection, RecordID: "device-d"}
	writeA := lakerecords.Write{Key: keyA, Raw: []byte(`{"name":"alpha-live"}`)}
	writeD := lakerecords.Write{Key: keyD, Raw: []byte(`{"name":"delta"}`)}
	writeA.OperationID = issueOperation(t, fresh, keyA)
	writeD.OperationID = issueOperation(t, fresh, keyD)
	var directReads, fullReads int
	traced := lakerecords.WithPublicationObserver(ctx, func(event lakerecords.PublicationEvent) {
		if event.Started && event.Phase == "bulk_heads.file" {
			directReads++
		}
		if event.Started && event.Phase == "bulk_heads.read" {
			fullReads++
		}
	})
	receipts, err := fresh.Submit(traced, []lakerecords.Write{writeA, writeD})
	if err != nil || len(receipts) != 2 || receipts[0].Revision != 3 || receipts[1].Revision != 1 {
		t.Fatalf("lazy revisions: %+v %v", receipts, err)
	}
	if directReads != 1 || fullReads != 0 {
		t.Fatalf("expected routed admission only: direct=%d fallback=%d", directReads, fullReads)
	}
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.heads WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)`, warehouse, "initial-load-v1").Scan(&heads); err != nil || heads != 2 {
		t.Fatalf("lazy head count %d: %v", heads, err)
	}
	startQueueWorker(t, fresh)
	waitReceipt(t, fresh, writeA, 3)
	waitReceipt(t, fresh, writeD, 1)
	updated, err := store.Get(ctx, keyA)
	if err != nil || updated.Revision != 3 || !bytes.Equal(updated.Raw, writeA.Raw) {
		t.Fatalf("ordinary replacement after bulk: %+v %v", updated, err)
	}
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.heads WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.bulk_imports WHERE namespace=$1 AND import_id=$2)`, warehouse, "initial-load-v1").Scan(&heads); err != nil || heads != 2 {
		t.Fatalf("unexpected collection-wide backfill %d: %v", heads, err)
	}
	t.Logf("bulk import committed/reconciled %d rows from %d segments; lazy heads=%d digest=%s", result.Rows, result.Segments, heads, result.ManifestDigest)
	assertRecordIdentitySource(t, control, warehouse, batchState(t, warehouse).snapshot)

	// Simulate the original object being gone after snapshot reclamation without
	// touching any actual bucket file. The current tombstone still owns revision 4.
	digest := sha256.Sum256([]byte("device-c"))
	partition := binary.LittleEndian.Uint64(digest[:8]) & uint64(plan.Partitions-1)
	if replaced, e := control.ExecContext(ctx, `UPDATE lake_admission.bulk_import_segments
 SET native_path=replace(native_path,'/data/bulk/','/data/reclaimed-fixture/')
 WHERE namespace=$1 AND path=$2 AND native_path LIKE '%/data/bulk/%'`,
		warehouse, fmt.Sprintf("part-%06d.parquet", partition)); e != nil {
		t.Fatal(e)
	} else if n, err := replaced.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("failed to simulate reclaimed partition: rows=%d err=%v", n, err)
	}
	recreate := newQueueWrite(t, fresh, collection, "device-c", `{"name":"recreated"}`)
	receipts, err = fresh.Submit(traced, []lakerecords.Write{recreate})
	if err != nil || len(receipts) != 1 || receipts[0].Revision != 5 || directReads != 2 || fullReads != 1 {
		t.Fatalf("reclaimed partition fallback: receipts=%+v direct=%d fallback=%d err=%v", receipts, directReads, fullReads, err)
	}
	waitReceipt(t, fresh, recreate, 5)
	t.Log("verified direct admission, absent new ID and native fallback for a reclaimed imported tombstone")
}

func assertRecordIdentitySource(t *testing.T, db *sql.DB, namespace string, snapshot int64) {
	t.Helper()
	var n int
	var got int64
	if err := db.QueryRow(`SELECT count(*),coalesce(max(snapshot_id),0) FROM lake_admission.record_identity_sources WHERE namespace=$1 AND version='verified-merge-lineage-v1'`, namespace).Scan(&n, &got); err != nil || n != 1 || got != snapshot {
		t.Fatalf("identity source count=%d snapshot=%d want=%d error=%v", n, got, snapshot, err)
	}
}

func TestLakeMaintenanceIdentityRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("local bucket gate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, control, store, admission, c := queueFixture(t)
	// Separate batches, overlapping ranges, then replacement supplies native
	// position deletes. This is ordinary admission, not seeded control evidence.
	for _, ids := range [][]string{{"a", "z"}, {"b", "y"}, {"a"}} {
		writes := make([]lakerecords.Write, 0, len(ids))
		for _, id := range ids {
			writes = append(writes, newQueueWrite(t, admission, c, id, `{"n":7}`))
		}
		// Ensure the third batch really replaces, rather than content-dedups.
		if len(ids) == 1 {
			writes[0].Raw = []byte(`{"n":9}`)
		}
		if _, err := admission.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
		if worked, err := admission.Step(ctx); !worked || err != nil {
			t.Fatal(worked, err)
		}
	}
	command, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{
		Binary: "/usr/local/bin/lake-compact", Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse, Namespace: "generic",
		Env: []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(), "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(), "LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey()},
	}, lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	base, err := command.Snapshot(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordIdentitySource(t, control, warehouse, base.Snapshot)
	if _, err = admission.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 2, Kind: "data", DataLayout: "larger-v1"}); err != nil {
		t.Fatal(err)
	}
	constraint := fmt.Sprintf("identity_recovery_%d", time.Now().UnixNano())
	if _, err = control.ExecContext(ctx, `ALTER TABLE lake_admission.record_identity_sources ADD CONSTRAINT `+constraint+` CHECK(namespace <> '`+warehouse+`') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = control.Exec(`ALTER TABLE lake_admission.record_identity_sources DROP CONSTRAINT IF EXISTS ` + constraint)
	})
	worked, err := admission.MaintenanceStep(ctx, command)
	if !worked || err == nil || !strings.Contains(err.Error(), constraint) {
		t.Fatal("checkpoint fault not exercised", worked, err)
	}
	after, err := command.Snapshot(ctx, c)
	if err != nil || after.Snapshot == base.Snapshot {
		t.Fatal("rewrite did not commit", after, err)
	}
	assertRecordIdentitySource(t, control, warehouse, base.Snapshot)
	if _, err = control.ExecContext(ctx, `ALTER TABLE lake_admission.record_identity_sources DROP CONSTRAINT `+constraint); err != nil {
		t.Fatal(err)
	}
	fresh, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	handoffReady(t, control, warehouse)
	if worked, err = fresh.MaintenanceStep(ctx, command); !worked || err != nil {
		t.Fatal("maintenance recovery", worked, err)
	}
	assertRecordIdentitySource(t, control, warehouse, after.Snapshot)
	for _, id := range []string{"a", "b", "y", "z"} {
		got, err := store.Get(ctx, jsonprofile.RecordKey{Collection: c, RecordID: id})
		want := `{"n":7}`
		if id == "a" {
			want = `{"n":9}`
		}
		if err != nil || !bytes.Equal(got.Raw, []byte(want)) {
			t.Fatal(id, got, err)
		}
	}
	// The next ordinary write must inherit the compacted snapshot's proof.
	w := newQueueWrite(t, fresh, c, "y", `{"n":11}`)
	if _, err = fresh.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	if worked, err = fresh.Step(ctx); !worked || err != nil {
		t.Fatal(worked, err)
	}
	latest, err := command.Snapshot(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordIdentitySource(t, control, warehouse, latest.Snapshot)
	t.Logf("IDENTITY_MAINTENANCE replacement_deletes=true checkpoint_recovery=true raw_records=4 subsequent_write=true base=%d compacted=%d latest=%d", base.Snapshot, after.Snapshot, latest.Snapshot)
}

func withBulkRegistrar(t *testing.T, store *lakerecords.Store, warehouse string) *lakerecords.Store {
	t.Helper()
	register, err := lakerecords.NewBulkRegisterCommand(lakerecords.MaintenanceCommandConfig{
		Binary: "/usr/local/bin/lake-compact", Catalog: lakeTestCatalogEndpoint(),
		Warehouse: warehouse, Namespace: "generic",
		Env: []string{
			"GOMAXPROCS=2",
			"LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(),
			"LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(),
			"LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(),
			"LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithBulkFileRegistrar(register)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// Exercise the first mixed merge against directly registered Parquet. The
// ordinary write fixture starts with different, fully profiled records.
func TestLakeBulkIntegerTotals(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("local bucket/control gate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, control, store, _, c := projectedQueueFixture(t)
	store = withBulkRegistrar(t, store, warehouse)
	a, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "plan")
	_, err = lakerecords.PrepareBulkImport(ctx, dir, c, func(ctx context.Context, yield func(lakerecords.BulkInput) error) error {
		for i := 1; i <= 64; i++ {
			id := fmt.Sprint(i)
			if err := yield(lakerecords.BulkInput{RecordID: id, Revision: 1, OperationID: "seed-" + id, Raw: []byte(fmt.Sprintf(`{"quantity":%d,"entries":[{"k":"v"}]}`, i))}); err != nil {
				return err
			}
		}
		return nil
	}, lakerecords.BulkPlanOptions{Partitions: 4, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.PublishBulkPlan(ctx, "test", dir); err != nil {
		t.Fatal(err)
	}
	r, err := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, UsePublishedFieldContracts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := 0; i < 16; i++ {
		if _, err = control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
			t.Fatal(err)
		}
		worked, err := a.ProjectionArtifactStep(ctx, r)
		if errors.Is(err, schemacatalog.ErrPending) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
	}
	check := func(sum string) {
		t.Helper()
		cut, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.ReleaseCut(context.Background(), cut)
		cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"q": {Path: []string{"quantity"}, Type: "integer"}}}}}
		plan := lakerecords.QueryPlan{Version: queryspec.JoinTreeV1, Collection: c.CollectionID, Output: c.CollectionID, Mode: "sum", SumField: "q"}
		out, err := r.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 100, Bytes: 4096})
		if err != nil || out.Count != 64 || out.Sum == nil || *out.Sum != sum || out.Strategy != "pinned_integer_total" {
			t.Fatal("aggregate", out, err)
		}
	}
	// Simulate an identity row whose population became known after sealing.
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET integer_totals=NULL WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	check("2080")
	del := newQueueWrite(t, a, c, "2", "")
	del.Delete = true
	del.Raw = nil
	if _, err := a.Submit(ctx, []lakerecords.Write{newQueueWrite(t, a, c, "1", `{"quantity":5}`), newQueueWrite(t, a, c, "extra", `{"quantity":7}`), del}); err != nil {
		t.Fatal(err)
	}
	recovered := false
	ctx = lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
		if e.Started && e.Phase == "totals.recovered_parent" {
			recovered = true
		}
	})
	if worked, err := a.Step(ctx); err != nil || !worked {
		t.Fatal(err)
	}
	if !recovered {
		t.Fatal("missing recovery from sealed parent")
	}
	check("2089")
}
