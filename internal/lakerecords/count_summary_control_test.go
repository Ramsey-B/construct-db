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

func TestCountSummaryWaitsForActiveOccurrenceReplacement(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	tenant := cut.Coverage.Tenant
	seedTrinoQueue(t, ctx, a, tenant)
	setActive := func(active bool) {
		t.Helper()
		if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET job_generation=CASE WHEN $2 THEN requested ELSE NULL END, backfill_required=$2
WHERE namespace=$1`, a.namespace, active); err != nil {
			t.Fatal(err)
		}
	}
	work, ok, err := a.claimCountSummaryProjectionWork(ctx)
	if err != nil || !ok {
		t.Fatal("initial count claim", ok, err)
	}
	setActive(true)
	if err = a.renewCountSummaryProjectionWork(ctx, work); !errors.Is(err, ErrConflict) {
		t.Fatal("old count attempt did not yield to the rebuild", err)
	}
	if err = a.releaseCountSummaryProjectionWork(ctx, work, 0); err != nil {
		t.Fatal(err)
	}
	if _, ok, err = a.claimCountSummaryProjectionWork(ctx); err != nil || ok {
		t.Fatal("obsolete cut claimed during replacement", ok, err)
	}
	// A protected historical cut can still be read while the replacement owns
	// the background lane.
	if err = a.UseFieldValueCut(ctx, cut, func(_ context.Context, snapshot TableSnapshot) error {
		if snapshot.SnapshotID != 21 {
			return ErrEvidence
		}
		return nil
	}); err != nil {
		t.Fatal("prior occurrence cut no longer readable", err)
	}
	setActive(false)
	if work, ok, err = a.claimCountSummaryProjectionWork(ctx); err != nil || !ok {
		t.Fatal("completed replacement did not unblock counts", ok, err)
	}
	if err = a.renewCountSummaryProjectionWork(ctx, work); err != nil {
		t.Fatal("current reducer could not renew", err)
	}
}

// Shared occurrence/control fixture. No task-runtime schema or tracing required.
func countControlFixture(t *testing.T, timeout ...time.Duration) (context.Context, *Admission, FieldValueCut) {
	t.Helper()
	return countControlFixtureWithOpen(t, "", nil, timeout...)
}

func countControlFixtureWithOpen(t *testing.T, namespace string, open func(context.Context, string) (context.Context, *sql.DB), timeout ...time.Duration) (context.Context, *Admission, FieldValueCut) {
	t.Helper()
	if os.Getenv("COUNT_TASK_CONTROL_TEST") != "1" {
		t.Skip("isolated PostgreSQL task-control qualification")
	}
	dsn := os.Getenv("LAKE_POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("explicit disposable control DSN required")
	}
	deadline := 45 * time.Second
	if len(timeout) > 0 {
		deadline = timeout[0]
	}
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	t.Cleanup(cancel)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	if open != nil {
		db.Close()
		ctx, db = open(ctx, dsn)
	}
	db.SetMaxOpenConns(12)
	t.Cleanup(func() { db.Close() })
	if namespace == "" {
		namespace = fmt.Sprintf("task_control_%d", time.Now().UnixNano())
	}
	a := &Admission{control: db, store: &Store{}, namespace: namespace}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "generic-tenant", CollectionID: "arbitrary-json"}
	scope := scopeKey(c)
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	uuid := "10000000-0000-0000-0000-000000000001"
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_task_test',$2,'21')`, a.namespace, uuid); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,
 expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,'complete','20000000-0000-0000-0000-000000000001','11','occurrences_task_test',$3,'21',64,64,$4,$5,'key')`, a.namespace, scope, uuid, fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
		t.Fatal(err)
	}
	cut, err := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: uuid, SnapshotID: 21, MetadataLocation: "s3://local-count-tasks/warehouse/metadata/v1.metadata.json"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return ctx, a, cut
}

// Schema publication holds the parent while incrementing schema_ready_epoch.
// The previous snapshot pin must not hold the work row as it waits for the
// same parent. Observe the actual blocked backend before testing that update.
func TestCountPreviousPublicationLockOrder(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), cut)
	source := fieldvalue.CountSummarySource{Coverage: cut.Coverage, Occurrences: fieldvalue.SourceCut{TableUUID: cut.Snapshot.TableUUID, Snapshot: "21"}}
	scope := scopeKey(fieldValueScope(source.Coverage.Scope))
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET count_transition=convert_to(jsonb_build_object('from','20','to','21','uuid',derived_table_uuid,'ids',jsonb_build_array('changed'))::text,'UTF8') WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var pid int
	if err = tx.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		prior, transition, e := a.countPrevious(ctx, source, cut.Table, cut.Snapshot)
		if e == nil && (transition == nil || prior.Snapshot.SnapshotID != 20) {
			e = fmt.Errorf("previous snapshot lost")
		}
		if prior.token != "" {
			e = errors.Join(e, a.ReleaseFieldValueCut(ctx, prior))
		}
		done <- e
	}()
	for {
		var waiting bool
		if err = a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err = <-done:
			t.Fatalf("pin did not wait for publication: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET schema_ready_epoch=schema_ready_epoch+1 WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	if err != nil {
		tx.Rollback()
	} else {
		err = tx.Commit()
	}
	if err = errors.Join(err, <-done); err != nil {
		t.Fatal(err)
	}
}

func TestCountRangeClaimsCoalescePendingFields(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	tenant := cut.Coverage.Tenant
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := a.control.ExecContext(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	notify := func() { exec(requestCountSummary, a.namespace, tenant) }
	claim := func(want bool) membershipProjectionWork {
		t.Helper()
		work, ok, err := a.claimCountSummaryProjectionWorkLease(ctx, false, 5*time.Minute, rangeCoalesceWindow)
		if err != nil || ok != want {
			t.Fatal("expected claim", want, "got", ok, err)
		}
		return work
	}
	finish := func(w membershipProjectionWork) {
		t.Helper()
		if err := a.finishCountSummaryProjectionWork(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	// Even if the previous count publication was long ago, the new burst
	// starts a fresh window. The last field publishes without a timer.
	seedTrinoQueue(t, ctx, a, tenant)
	exec(`UPDATE lake_admission.count_summary_projection_work SET ready_at=now()-interval '1 hour',completed=requested WHERE namespace=$1`, a.namespace)
	exec(`UPDATE lake_admission.field_value_work SET backfill_required=false WHERE namespace=$1`, a.namespace)
	notify()
	claim(false)
	exec(`UPDATE lake_admission.field_value_work SET completed=requested WHERE namespace=$1`, a.namespace)
	notify()
	w := claim(true)
	if w.Requested != 3 {
		t.Fatal("lost notification", w.Requested)
	}
	finish(w)
	// A continuous stream may not push the first notification forward.
	exec(`UPDATE lake_admission.field_value_work SET requested=requested+1 WHERE namespace=$1`, a.namespace)
	notify()
	claim(false)
	exec(`UPDATE lake_admission.count_summary_projection_work SET ready_at=now()-interval '5 seconds' WHERE namespace=$1`, a.namespace)
	notify()
	finish(claim(true))
	// Registration or cleanup interrupted under the previous owner needs
	// recovery immediately, even if more fields are still in flight.
	notify()
	claim(false)
	exec(`INSERT INTO lake_admission.digest_range_operations(namespace,tenant,kind,payload,checksum) VALUES($1,$2,'register','{}','stub')`, a.namespace, tenant)
	finish(claim(true))
}
