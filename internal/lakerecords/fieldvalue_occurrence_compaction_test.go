package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"testing"
	"time"
)

func TestOccurrenceCompactionPreservesCoverageAndPins(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("occurrence_compact_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const table = "occurrences_v2_s0000"
	const uuid = "00000000-0000-0000-0000-000000000009"
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'tenant','items')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
 (namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,posting_content_revision,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
 VALUES($1,$2,2,2,false,'complete',$3,'11',$4,$3,'31',$5,$3,'41','content-stable',7,7,$6,$7,'key-v1')`, a.namespace, scope, uuid, table, table+"_p", fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot,compaction_due) VALUES($1,$2,$3,'31',true)`, a.namespace, table, uuid); err != nil {
		t.Fatal(err)
	}
	current := int64(31)
	load := func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: uuid, SnapshotID: current, MetadataLocation: "s3://fixture/one.metadata.json"}, nil
	}
	pin, err := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseFieldValueCut(context.Background(), pin)
	// A new optional pin during expiration is unavailable, not corrupt. The
	// existing reader pin remains durable, and no unprotected new pin is issued.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='expiring' WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
		t.Fatal(err)
	}
	_, captureErr := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load)
	if !selectionUnavailable(ctx, captureErr) || errors.Is(captureErr, ErrEvidence) {
		t.Fatal("maintenance escaped optional fallback", captureErr)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET table_uuid='00000000-0000-0000-0000-000000000008' WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
		t.Fatal(err)
	}
	_, captureErr = a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load)
	if selectionUnavailable(ctx, captureErr) || !errors.Is(captureErr, ErrEvidence) {
		t.Fatal("maintenance concealed wrong UUID", captureErr)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='idle',table_uuid=$3 WHERE namespace=$1 AND table_name=$2`, a.namespace, table, uuid); err != nil {
		t.Fatal(err)
	}
	executor := fieldValueCompactionExecutorFunc(func(context.Context, string, string, int64, TableSnapshot) (MaintenanceOutcome, error) {
		current = 7
		return MaintenanceOutcome{Snapshot: 7}, nil
	})
	out, err := a.CompactFieldValueTable(ctx, table, load, executor, false)
	if err != nil || !out.Active {
		t.Fatal(out, err)
	}
	var derived, posting, content string
	var completed int64
	if err = db.QueryRowContext(ctx, `SELECT derived_snapshot,posting_snapshot,posting_content_revision,completed FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&derived, &posting, &content, &completed); err != nil {
		t.Fatal(err)
	}
	if derived != "7" || posting != "41" || content != "content-stable" || completed != 2 {
		t.Fatal("changed semantic coverage", derived, posting, content, completed)
	}
	var pins int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_pins WHERE namespace=$1 AND table_name=$2 AND snapshot='31'`, a.namespace, table).Scan(&pins); err != nil || pins != 1 {
		t.Fatal("old reader pin lost", pins, err)
	}
	// Incremental work does not require a backfill job marker. Both kinds of
	// pending semantic work must keep their old published physical cut.
	for _, pending := range []struct {
		job       any
		requested int64
		backfill  bool
	}{{nil, 3, false}, {int64(3), 3, false}, {nil, 2, true}} {
		if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=$4,job_generation=$3,backfill_required=$5,derived_snapshot='7' WHERE namespace=$1 AND scope=$2`, a.namespace, scope, pending.job, pending.requested, pending.backfill); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET observed_snapshot='7',reclaim_state='idle',compaction_due=true WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
			t.Fatal(err)
		}
		current = 7
		executor = fieldValueCompactionExecutorFunc(func(context.Context, string, string, int64, TableSnapshot) (MaintenanceOutcome, error) {
			current = 5
			return MaintenanceOutcome{Snapshot: 5}, nil
		})
		if _, err = a.CompactFieldValueTable(ctx, table, load, executor, false); err != nil {
			t.Fatal(err)
		}
		if err = db.QueryRowContext(ctx, `SELECT derived_snapshot FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&derived); err != nil || derived != "7" {
			t.Fatal("pending semantic work cut advanced", pending, derived, err)
		}
	}

}

func TestOccurrenceCompactionMigration(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("occurrence_migration_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// Transactional DDL tests the upgrade and rolls back without altering other
	// namespaces. Run only on the isolated PostgreSQL test stack.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `ALTER TABLE lake_admission.field_value_shards RENAME COLUMN compaction_due TO posting_compaction_due`); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"occurrences_v2_s0000", "occurrences_v2_s0000_p"} {
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot,posting_compaction_due) VALUES($1,$2,'00000000-0000-0000-0000-000000000009','11',$3)`, a.namespace, table, table == "occurrences_v2_s0000_p"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = tx.ExecContext(ctx, fieldValueWorkDDL); err != nil {
		t.Fatal(err)
	}
	var due int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_shards WHERE namespace=$1 AND compaction_due`, a.namespace).Scan(&due); err != nil || due != 2 {
		t.Fatal("upgrade lost due work", due, err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET compaction_due=false WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, fieldValueWorkDDL); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_shards WHERE namespace=$1 AND compaction_due`, a.namespace).Scan(&due); err != nil || due != 0 {
		t.Fatal("restart requeued completed maintenance", due, err)
	}
}
