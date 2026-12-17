package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"jsonstorage/internal/jsonprofile"
	"testing"
	"time"
)

func TestFieldValueCompactionSupersededBase(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("compaction_recovery_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const table = "occurrences_v2_s0000_p"
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000009", SnapshotID: 31, MetadataLocation: "s3://fixture/table/one.metadata.json"}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot,compaction_due) VALUES($1,$2,$3,'31',true)`, a.namespace, table, base.TableUUID); err != nil {
		t.Fatal(err)
	}
	scope := scopeKey(jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"})
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'tenant','items')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,coverage_status,posting_table_name,posting_table_uuid,posting_snapshot,posting_content_revision,job_generation,
source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot)
VALUES($1,$2,5,2,'complete',$3,$4,'31','content-before',3,$4,'11','occurrences_v2_s0000',$4,'21')`, a.namespace, scope, table, base.TableUUID); err != nil {
		t.Fatal(err)
	}
	assertCoverageUnchanged := func() {
		t.Helper()
		var snapshot, content, status string
		var completed, generation int64
		if err := db.QueryRowContext(ctx, `SELECT posting_snapshot,posting_content_revision,coverage_status,completed,job_generation
FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).
			Scan(&snapshot, &content, &status, &completed, &generation); err != nil {
			t.Fatal(err)
		}
		if snapshot != "31" || content != "content-before" || status != "complete" || completed != 2 || generation != 3 {
			t.Fatal("physical progress advanced active indexing coverage", snapshot, content, status, completed, generation)
		}
	}
	head := base
	head.SnapshotID = 7 // opaque IDs: newer is not necessarily numerically larger
	load := func(context.Context, string) (TableSnapshot, error) { return head, nil }
	var operations []string
	unknown := errors.New("unknown child outcome")
	failure := unknown
	executor := fieldValueCompactionExecutorFunc(func(_ context.Context, _ string, op string, _ int64, captured TableSnapshot) (MaintenanceOutcome, error) {
		operations = append(operations, op)
		if failure != nil {
			return MaintenanceOutcome{}, failure
		}
		if captured.SnapshotID != head.SnapshotID {
			t.Fatal("did not capture physical head")
		}
		return MaintenanceOutcome{Snapshot: head.SnapshotID, Noop: true}, nil
	})
	_, err := a.CompactFieldValueTable(ctx, table, load, executor, false)
	if !errors.Is(err, unknown) {
		t.Fatal(err)
	}
	cut, active, err := a.beginFieldValueCompaction(ctx, table, false)
	if err != nil || !active || cut.base.SnapshotID != 31 || cut.generation != 1 {
		t.Fatal("unknown outcome changed durable base", cut, err)
	}
	cut.base.MetadataLocation = base.MetadataLocation
	failure = errMaintenanceBaseSuperseded
	if _, err = a.CompactFieldValueTable(ctx, table, load, executor, false); !errors.Is(err, errMaintenanceBaseSuperseded) {
		t.Fatal(err)
	}
	if operations[0] != operations[1] {
		t.Fatal("unknown operation was not replayed")
	}
	assertCoverageUnchanged()
	if _, err = a.beginFieldValueWrite(ctx, table); !errors.Is(err, ErrBackpressure) {
		t.Fatal("rebase released fence", err)
	}
	if err = a.rebaseFieldValueCompaction(ctx, cut, head); !errors.Is(err, ErrConflict) {
		t.Fatal("stale recovery won CAS", err)
	}
	if err = a.publishFieldValueCompaction(ctx, cut, base, true); !errors.Is(err, ErrConflict) {
		t.Fatal("old turn published after rebase", err)
	}
	failure = nil
	if result, err := a.CompactFieldValueTable(ctx, table, load, executor, false); err != nil || !result.Active || !result.Outcome.Noop || result.Generation != 2 {
		t.Fatal(result, err)
	}
	if operations[2] == operations[1] {
		t.Fatal("new base reused old operation")
	}
	assertCoverageUnchanged()
	token, err := a.beginFieldValueWrite(ctx, table)
	if err != nil {
		t.Fatal("writer did not recover", err)
	}
	if err = a.finishFieldValueWrite(table, token); err != nil {
		t.Fatal(err)
	}
	wrong := head
	wrong.TableUUID = "00000000-0000-0000-0000-000000000008"
	if err = a.rebaseFieldValueCompaction(ctx, cut, wrong); !errors.Is(err, ErrEvidence) {
		t.Fatal("foreign UUID accepted", err)
	}
}
