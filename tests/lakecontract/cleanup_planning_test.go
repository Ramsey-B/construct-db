package lakecontract

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/lakerecords"
)

// Real catalog history, not fabricated snapshot IDs. No object deletion here;
// the separate five-mode physical reclamation suite covers that phase.
func TestLakeCleanupPlanning(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_PLANNING") != "1" {
		t.Skip("explicit incremental history qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	warehouse, control, store, a, c := queueFixture(t)
	load := lakeQueryLoader(t, warehouse)
	publishQueue(t, a, newQueueWrite(t, a, c, "held", `{"unchanged":true}`))
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	held := batchState(t, warehouse)
	heldRows := compactRows(t, warehouse, held)
	for i := 0; i < 72; i++ {
		publishQueue(t, a, newQueueWrite(t, a, c, fmt.Sprintf("history-%03d", i), fmt.Sprintf(`{"value":%d}`, i)))
	}
	base := batchState(t, warehouse)
	currentRows := compactRows(t, warehouse, base)
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	rows, err := engine.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?) ORDER BY snapshot_id`, base.path)
	if err != nil {
		t.Fatal(err)
	}
	var all, drop []int64
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		all = append(all, id)
		if id != held.snapshot && id != base.snapshot && len(drop) < 16 {
			drop = append(drop, id)
		}
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil || len(all) <= 64 || len(drop) != 16 {
		t.Fatal("long history missing", len(all), err)
	}
	r, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, ready, e := a.CleanupPlanStep(ctx, r, load, drop); e != nil || ready {
		t.Fatal("initialization", ready, e)
	}
	if e := a.ReleaseRetention(ctx, r); !errors.Is(e, lakerecords.ErrBackpressure) {
		t.Fatal("unfinished proof released", e)
	}
	if _, _, e := a.CleanupPlanStep(ctx, r, load, drop[:1]); !errors.Is(e, lakerecords.ErrConflict) {
		t.Fatal("changed selection accepted", e)
	}
	cursor := func() int {
		t.Helper()
		var n int
		if e := control.QueryRow(`SELECT cursor FROM lake_admission.cleanup_plans WHERE namespace=$1`, warehouse).Scan(&n); e != nil {
			t.Fatal(e)
		}
		return n
	}
	if cursor() != 0 {
		t.Fatal("initial turn scanned history")
	}
	cfg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*cfg)}
	faultDB := sql.OpenDB(fault)
	defer faultDB.Close()
	faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	fault.armed.Store(19)
	if j, ready, e := faultA.CleanupPlanStep(ctx, r, load, drop); !errors.Is(e, errOwnerReply) || ready || j.Selection.Digest != "" {
		t.Fatal("lost checkpoint reply", ready, e)
	}
	if cursor() != 8 {
		t.Fatal("successful checkpoint lost")
	}
	restarted, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if _, ready, e := restarted.CleanupPlanStep(ctx, r, load, drop); e != nil || ready || cursor() != 16 {
		t.Fatal("restart did not advance one bounded batch", ready, e)
	}
	// Catalog identity changes never advance the saved cursor.
	changed := func(ctx context.Context, name string) (lakerecords.TableSnapshot, error) {
		s, e := load(ctx, name)
		s.MetadataLocation = strings.Replace(s.MetadataLocation, ".metadata.json", "-changed.metadata.json", 1)
		return s, e
	}
	if _, _, e := a.CleanupPlanStep(ctx, r, changed, drop); !errors.Is(e, lakerecords.ErrConflict) || cursor() != 16 {
		t.Fatal("changed base advanced proof", e)
	}
	// A stale controller may finish the same immutable scan, but cannot overwrite
	// a newer checkpoint. Its live attempt also prevents planning cancellation.
	entered, release := make(chan struct{}), make(chan struct{})
	late := make(chan error, 1)
	first := true
	slow := func(ctx context.Context, name string) (lakerecords.TableSnapshot, error) {
		if first {
			first = false
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return lakerecords.TableSnapshot{}, ctx.Err()
			}
		}
		return load(ctx, name)
	}
	go func() { _, _, e := a.CleanupPlanStep(ctx, r, slow, drop); late <- e }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if e := a.CancelCleanup(ctx, r); !errors.Is(e, lakerecords.ErrBackpressure) {
		close(release)
		<-late
		t.Fatal("active scan cancelled", e)
	}
	if _, ready, e := restarted.CleanupPlanStep(ctx, r, load, drop); e != nil || ready || cursor() != 24 {
		close(release)
		<-late
		t.Fatal("competing progress", ready, e)
	}
	close(release)
	if e := <-late; !errors.Is(e, lakerecords.ErrConflict) || cursor() != 24 {
		t.Fatal("stale checkpoint advanced", e)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- restarted.RunCleanupPlanning(runCtx, load, time.Millisecond, func(e error) { t.Log("planning recovery", e) })
	}()
	defer func() { stop(); <-done }()
	var job lakerecords.CleanupJob
	for {
		job, err = a.CleanupJob(ctx, c)
		if err == nil {
			break
		}
		if !errors.Is(err, lakerecords.ErrNotFound) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if job.State != "prepared" || len(job.Selection.RetainedSnapshots) != len(all)-16 || job.Selection.RetainedFiles != -1 || job.Selection.Reachability != "manifest-pages-v1" || len(job.Selection.RetainedPaths) != 0 || len(job.Selection.CandidateFiles) != 0 {
		t.Fatal("incomplete history proof", job.State, len(job.Selection.RetainedSnapshots), job.Selection.RetainedFiles, len(job.Selection.CandidateFiles))
	}
	var active int
	if err = control.QueryRow(`SELECT count(*) FROM lake_admission.cleanup_plans WHERE namespace=$1 AND active`, warehouse).Scan(&active); err != nil || active != 0 {
		t.Fatal(active, err)
	}
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	if _, err = a.ExpireCleanup(ctx, r, cmd); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRetention(ctx, r); err != nil {
		t.Fatal(err)
	}
	paused := time.Since(started)
	var remaining int
	after := batchState(t, warehouse)
	if err = engine.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_snapshots(?)`, after.path).Scan(&remaining); err != nil || remaining != len(all)-16 {
		t.Fatal(remaining, err)
	}
	assertCompactRows(t, warehouse, held, heldRows)
	assertCompactRows(t, warehouse, after, currentRows)
	publishQueue(t, a, newQueueWrite(t, a, c, "after-cleanup", `{"published":true}`))
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	t.Logf("CLEANUP_PLANNING_RESULT warehouse=%s snapshots=%d expired=16 remaining=%d max_pages_per_turn=8 lost_reply_recovered=true original_cut_exact=true current_exact=true subsequent_write=true pause_ms=%d", warehouse, len(all), remaining, paused.Milliseconds())
}

func TestLakeCleanupPlanningCancel(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_PLANNING") != "1" {
		t.Skip("explicit planning cancellation qualification")
	}
	ctx := context.Background()
	warehouse, _, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "one", `{"n":1}`))
	old := batchState(t, warehouse)
	publishQueue(t, a, newQueueWrite(t, a, c, "two", `{"n":2}`))
	load := lakeQueryLoader(t, warehouse)
	r, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.CleanupPlanStep(ctx, r, load, []int64{old.snapshot}); err != nil {
		t.Fatal(err)
	}
	if err = a.CancelCleanup(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.CleanupPlanStep(ctx, r, load, []int64{old.snapshot}); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatal("cancelled proof revived", err)
	}
	if err = a.ReleaseRetention(ctx, r); err != nil {
		t.Fatal(err)
	}
	next, err := a.ReserveRetention(ctx, c, r.Generation, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = a.CleanupPlanStep(ctx, next, load, []int64{old.snapshot}); err != nil {
		t.Fatal("cancelled slot not reusable", err)
	}
	if err = a.CancelCleanup(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRetention(ctx, next); err != nil {
		t.Fatal(err)
	}
}
