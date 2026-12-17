package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

type fieldValueCompactionExecutorFunc func(context.Context, string, string, int64, TableSnapshot) (MaintenanceOutcome, error)

func (f fieldValueCompactionExecutorFunc) CompactFieldValue(ctx context.Context, table, operation string, generation int64, base TableSnapshot) (MaintenanceOutcome, error) {
	return f(ctx, table, operation, generation, base)
}

func TestFieldValueCompactionRebindsPhysicalCutOnly(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("field_value_compact_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	scope := scopeKey(c)
	postingTable := "occurrences_v9_s0000_p"
	postingUUID := "00000000-0000-0000-0000-000000000009"
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,
posting_content_revision,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,'11','occurrences_v9_s0000',$4,'21',$5,$6,'31','31',7,7,$7,$8,'key-v1')`,
		a.namespace, scope, "00000000-0000-0000-0000-000000000001",
		"00000000-0000-0000-0000-000000000008", postingTable, postingUUID,
		fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot,compaction_due)
VALUES($1,$2,$3,'31',true)`, a.namespace, postingTable, postingUUID); err != nil {
		t.Fatal(err)
	}
	current := int64(31)
	load := func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: postingUUID, SnapshotID: current, MetadataLocation: "s3://fixture/postings/31.metadata.json"}, nil
	}
	calls := 0
	executor := fieldValueCompactionExecutorFunc(func(runCtx context.Context, table, operation string, generation int64, base TableSnapshot) (MaintenanceOutcome, error) {
		calls++
		if table != postingTable || operation == "" || generation != int64(calls) || base.SnapshotID != current {
			t.Fatalf("unbound compaction call table=%s operation=%s generation=%d base=%+v current=%d", table, operation, generation, base, current)
		}
		if _, writeErr := a.beginFieldValueWrite(runCtx, postingTable); !errors.Is(writeErr, ErrBackpressure) {
			t.Fatal("posting write entered compacting shard", writeErr)
		}
		cut, captureErr := a.CaptureFieldValuePostingCut(runCtx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load)
		if captureErr != nil || cut.Snapshot.SnapshotID != current || !cut.Valid() {
			t.Fatal("reader could not retain old compacting cut", cut, captureErr)
		}
		if captureErr = a.ReleaseFieldValueCut(runCtx, cut); captureErr != nil {
			t.Fatal(captureErr)
		}
		if calls == 1 {
			// Iceberg snapshot IDs are opaque, not monotonic counters. Prove a
			// numerically smaller committed replacement is accepted.
			current = 7
			return MaintenanceOutcome{Snapshot: current}, nil
		}
		return MaintenanceOutcome{Snapshot: current, Noop: true}, nil
	})
	if result, compactErr := a.CompactFieldValueTable(ctx, postingTable, load, executor, false); compactErr != nil || !result.Active {
		t.Fatal("first compaction", result.Active, compactErr)
	}
	// The rejected writer above owns the next idle admission before another
	// automatic compaction turn. Serving it does not change table contents.
	token, err := a.beginFieldValueWrite(ctx, postingTable)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.finishFieldValueWrite(postingTable, token); err != nil {
		t.Fatal(err)
	}
	var physical, content, state string
	var due bool
	var commits int
	if err = db.QueryRowContext(ctx, `SELECT w.posting_snapshot,w.posting_content_revision,s.reclaim_state,s.compaction_due,s.commits_since_reclaim
FROM lake_admission.field_value_work w JOIN lake_admission.field_value_shards s
 ON s.namespace=w.namespace AND s.table_name=w.posting_table_name
WHERE w.namespace=$1 AND w.scope=$2`, a.namespace, scope).Scan(&physical, &content, &state, &due, &commits); err != nil {
		t.Fatal(err)
	}
	if physical != "7" || content != "31" || state != "idle" || !due || commits != fieldValueReclaimThreshold {
		t.Fatalf("physical/content rebind mismatch physical=%s content=%s state=%s due=%t commits=%d", physical, content, state, due, commits)
	}
	// Cleanup debt must not cause already-settled compaction to be requeued.
	// Set independent physical write debt and retain large cleanup history.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET commits_since_compaction=17,commits_since_reclaim=99 WHERE namespace=$1 AND table_name=$2`, a.namespace, postingTable); err != nil {
		t.Fatal(err)
	}
	// Model a complete collection descriptor left on an older physical cut by
	// an earlier publication. A terminal no-op must rebase it too; otherwise
	// exact reclamation retains its obsolete files forever.
	olderCollection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "users"}
	olderScope := scopeKey(olderCollection)
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, olderScope, olderCollection.TenantID, olderCollection.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,
posting_content_revision,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,'11','occurrences_v9_s0000',$4,'21',$5,$6,'19','19',7,7,$7,$8,'key-v1')`,
		a.namespace, olderScope, "00000000-0000-0000-0000-000000000002",
		"00000000-0000-0000-0000-000000000008", postingTable, postingUUID,
		fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
		t.Fatal(err)
	}
	if result, compactErr := a.CompactFieldValueTable(ctx, postingTable, load, executor, false); compactErr != nil || !result.Active {
		t.Fatal("terminal compaction", result.Active, compactErr)
	}
	if err = db.QueryRowContext(ctx, `SELECT posting_snapshot,posting_content_revision FROM lake_admission.field_value_work
WHERE namespace=$1 AND scope=$2`, a.namespace, olderScope).Scan(&physical, &content); err != nil || physical != "7" || content != "19" {
		t.Fatal("terminal no-op did not rebind older physical cut", physical, content, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT compaction_due,reclaim_state,commits_since_reclaim FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2`, a.namespace, postingTable).Scan(&due, &state, &commits); err != nil || due || state != "idle" || commits != 99 || calls != 2 {
		t.Fatal("noop did not settle compaction", due, state, commits, calls, err)
	}
	var compactCommits int
	if err = db.QueryRowContext(ctx, `SELECT commits_since_compaction FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2`, a.namespace, postingTable).Scan(&compactCommits); err != nil || compactCommits != 0 {
		t.Fatal("compaction debt not reset independently", compactCommits, err)
	}

}

// Capture holds a descriptor FOR SHARE before checking the shard. Once
// compaction is waiting for that descriptor, capture must still be able
// to lock the shard. A terminal turn must move even previously busy rows.
func TestFieldValueCompactionReaderLockOrder(t *testing.T) {
	ctx, a, initial := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), initial)
	db := a.control
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET completed=requested,backfill_required=false WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	cut, ok, err := a.beginFieldValueCompaction(ctx, initial.Table, true)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	cut.base.MetadataLocation = initial.Snapshot.MetadataLocation
	next := cut.base
	next.SnapshotID++
	next.MetadataLocation = "s3://local-count-tasks/warehouse/metadata/v2.metadata.json"
	reader, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback()
	var pid int
	if err = reader.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM lake_admission.field_value_work WHERE namespace=$1 FOR SHARE`, a.namespace).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.publishFieldValueCompaction(ctx, cut, next, false) }()
	for {
		var blocked bool
		if err = db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case err = <-done:
			t.Fatal("publication skipped a locked descriptor", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	var state string
	err = reader.QueryRowContext(ctx, `SELECT reclaim_state FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2 FOR UPDATE NOWAIT`, a.namespace, initial.Table).Scan(&state)
	_ = reader.Rollback()
	if publishErr := <-done; err != nil || state != "compacting" || publishErr != nil {
		t.Fatal("reader blocked by compaction", state, err, publishErr)
	}
	if err = a.publishFieldValueCompaction(ctx, cut, cut.base, true); !errors.Is(err, ErrConflict) {
		t.Fatal("stale publication accepted", err)
	}
	var physical string
	if err = db.QueryRowContext(ctx, `SELECT derived_snapshot FROM lake_admission.field_value_work WHERE namespace=$1`, a.namespace).Scan(&physical); err != nil || physical != fmtSnapshot(next.SnapshotID) {
		t.Fatal("descriptor lost or rolled back", physical, err)
	}
}
