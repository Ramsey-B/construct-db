package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Real control transactions, including the ordinary maintenance completion
// fence. Native content verification and bucket execution have separate tests.
func TestMaintenanceCoverageBinding(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	c := fieldValueScope(old.Coverage.Scope)
	scope := scopeKey(c)
	current := TableSnapshot{TableUUID: old.Coverage.Source.TableUUID, SnapshotID: 12,
		MetadataLocation: "s3://test/raw/metadata/12.metadata.json", parentKnown: true, parentSnapshotID: 11,
		maintenanceIdentity: "exact-rewrite-identities-v1", maintenanceContent: maintenanceContentVersion}
	a.store.load = func(context.Context, string) (TableSnapshot, error) { return current, nil }
	spec := MaintenanceSpec{Version: 2, Kind: "manifests"}
	wire, _ := json.Marshal(spec)
	job := MaintenanceJob{Collection: c, Generation: 1, Spec: spec, Base: MaintenanceBase{current.TableUUID, 11}}
	install := func() {
		t.Helper()
		job.Operation = maintenanceOperation(a.namespace, scope, job.Generation)
		current.maintenanceOperation = job.Operation
		_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.maintenance(namespace,scope,generation,specification,active,table_uuid,snapshot)
VALUES($1,$2,$3,$4,true,$5,$6) ON CONFLICT(namespace,scope) DO UPDATE SET generation=excluded.generation,specification=excluded.specification,active=true,complete=false,table_uuid=excluded.table_uuid,snapshot=excluded.snapshot,result_snapshot=NULL,noop=NULL`,
			a.namespace, scope, job.Generation, string(wire), job.Base.TableUUID, job.Base.Snapshot)
		if err != nil {
			t.Fatal(err)
		}
	}
	capture := func() FieldValueCut {
		t.Helper()
		cut, err := a.CaptureFieldValueCut(ctx, old.Coverage.Scope, func(context.Context, string) (TableSnapshot, error) { return old.Snapshot, nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.ReleaseFieldValueCut(context.Background(), cut) })
		return cut
	}
	epoch := func() int64 {
		t.Helper()
		var n int64
		if err := a.control.QueryRowContext(ctx, `SELECT revision FROM lake_admission.count_summary_source_epochs WHERE namespace=$1 AND tenant=$2`, a.namespace, c.TenantID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	initialEpoch := epoch()
	reader := &QueryReader{admission: a}
	content := func(s TableSnapshot) TableSnapshot {
		t.Helper()
		if err := reader.bindSchemaContent(ctx, c, &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	original := schemaSnapshotIdentity(c, TableSnapshot{TableUUID: current.TableUUID, SnapshotID: 11})
	install()
	// A verified native result cannot advance metadata for a stale reservation.
	stale := job
	stale.Generation++
	if err := a.finishMaintenance(ctx, stale, MaintenanceOutcome{Snapshot: 12}); !errors.Is(err, ErrConflict) {
		t.Fatal("stale completion", err)
	}
	if capture().coversRaw(current) {
		t.Fatal("stale completion carried coverage")
	}
	var schemaBindings int
	if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_content_sources WHERE namespace=$1`, a.namespace).Scan(&schemaBindings); err != nil || schemaBindings != 0 {
		t.Fatal("stale completion committed schema identity", schemaBindings, err)
	}
	// The exact native operation can precede its fenced control completion.
	// Readers must bind that gap without publishing a new intermediate schema.
	if schemaSnapshotIdentity(c, content(current)) != original {
		t.Fatal("native/control completion gap changed schema identity")
	}
	for _, damage := range []string{"operation", "parent", "content"} {
		bad := current
		switch damage {
		case "operation":
			bad.maintenanceOperation = "another-operation"
		case "parent":
			bad.parentSnapshotID = 9
		case "content":
			bad.maintenanceContent = ""
		}
		if content(bad).SchemaSnapshotID != 0 {
			t.Fatal("unproven native completion inherited schema", damage)
		}
	}
	// SQL rollback leaves neither an alias nor count/membership invalidation.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.carryMaintenanceCoverage(ctx, tx, job, &current); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = a.carrySchemaContent(ctx, tx, job, &current); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if capture().coversRaw(current) {
		t.Fatal("rolled-back coverage escaped")
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_content_sources WHERE namespace=$1`, a.namespace).Scan(&schemaBindings); err != nil || schemaBindings != 0 {
		t.Fatal("rolled-back schema identity escaped", schemaBindings, err)
	}
	// Full completion is recoverable after a lost response; neither replay nor
	// physical rewrites alter the extraction source or its source-vector epoch.
	for i := 0; i < 2; i++ {
		if err = a.finishMaintenance(ctx, job, MaintenanceOutcome{Snapshot: 12}); err != nil {
			t.Fatal(err)
		}
	}
	first := capture()
	if !first.coversRaw(current) || !reflect.DeepEqual(first.Coverage, old.Coverage) || epoch() != initialEpoch {
		t.Fatal("rewrite invalidated logical coverage", first, epoch())
	}
	firstSchema := content(current)
	if firstSchema.SnapshotID != 12 || schemaSnapshotIdentity(c, firstSchema) != original {
		t.Fatal("verified rewrite changed schema identity or physical target", firstSchema)
	}
	// Independent readers and restart observe the same durable binding.
	restarted := &QueryReader{admission: &Admission{control: a.control, namespace: a.namespace}}
	restartedCut := current
	if err = restarted.bindSchemaContent(ctx, c, &restartedCut); err != nil || restartedCut.SchemaSnapshotID != 11 {
		t.Fatal("restart lost schema identity", restartedCut, err)
	}
	if old.coversRaw(current) {
		t.Fatal("previously captured cut was mutated")
	}
	if !old.coversRaw(TableSnapshot{TableUUID: current.TableUUID, SnapshotID: 11}) {
		t.Fatal("old source lost")
	}
	if err = a.UseFieldValueCut(ctx, old, func(context.Context, TableSnapshot) error { return nil }); err != nil {
		t.Fatal("old pin lost", err)
	}
	// A second physical rewrite extends the exact chain, without an unbounded
	// history table. An already captured alias remains valid for its old cut.
	job.Generation++
	job.Base.Snapshot = 12
	current.parentSnapshotID, current.SnapshotID = 12, 13
	install()
	if err = a.finishMaintenance(ctx, job, MaintenanceOutcome{Snapshot: 13}); err != nil {
		t.Fatal(err)
	}
	second := capture()
	if !second.coversRaw(current) || !reflect.DeepEqual(second.Coverage, old.Coverage) || epoch() != initialEpoch {
		t.Fatal("chain failed", second)
	}
	if schemaSnapshotIdentity(c, content(current)) != original || firstSchema.SnapshotID != 12 {
		t.Fatal("schema chain or previous captured source changed")
	}
	if !first.coversRaw(TableSnapshot{TableUUID: current.TableUUID, SnapshotID: 12}) || first.coversRaw(current) {
		t.Fatal("old alias changed")
	}
	var aliases int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_equivalence WHERE namespace=$1`, a.namespace).Scan(&aliases); err != nil || aliases != 1 {
		t.Fatal(aliases, err)
	}
	// A replacement/delete (or unknown intervening snapshot) cannot inherit
	// content equivalence. Its index publication also cannot inherit an alias
	// attached to an earlier extraction source.
	changed := current
	changed.SnapshotID = 14
	changed.SchemaSnapshotID = 11 // A stale loader hint cannot cross a mutation.
	if schemaSnapshotIdentity(c, content(changed)) == original {
		t.Fatal("mutation inherited old schema")
	}
	other := current
	other.TableUUID = "00000000-0000-0000-0000-000000000099"
	if content(other).SchemaSnapshotID != 0 {
		t.Fatal("recreated table inherited schema")
	}
	for _, otherCollection := range []jsonprofile.Collection{{TenantID: c.TenantID, CollectionID: "other"}, {TenantID: "other", CollectionID: c.CollectionID}} {
		s := current
		if err := reader.bindSchemaContent(ctx, otherCollection, &s); err != nil || s.SchemaSnapshotID != 0 {
			t.Fatal("schema content crossed scope", err)
		}
	}
	if second.coversRaw(changed) {
		t.Fatal("mutation inherited physical alias")
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='14' WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	newIndex := capture()
	if newIndex.coversRaw(current) || !newIndex.coversRaw(changed) || newIndex.equivalentSnapshot != 0 {
		t.Fatal("new index inherited old alias", newIndex)
	}
	// A rewrite of a lagging source must not jump across the mutation.
	job.Generation++
	job.Base.Snapshot = 13
	current.parentSnapshotID, current.SnapshotID = 13, 15
	install()
	if err = a.finishMaintenance(ctx, job, MaintenanceOutcome{Snapshot: 15}); err != nil {
		t.Fatal(err)
	}
	if capture().coversRaw(current) {
		t.Fatal("unrelated coverage carried")
	}
}

func TestMaintenanceCoverageRequiresContentProof(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	job := MaintenanceJob{Collection: fieldValueScope(old.Coverage.Scope), Base: MaintenanceBase{old.Coverage.Source.TableUUID, 11}}
	for _, marker := range []string{"", "exact-rewrite-identities-v1", "unknown-records-version"} {
		after := &TableSnapshot{TableUUID: job.Base.TableUUID, SnapshotID: 12, maintenanceContent: marker}
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = a.carryMaintenanceCoverage(ctx, tx, job, after); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_equivalence WHERE namespace=$1`, a.namespace).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestMaintenanceCoverageLatePublication(t *testing.T) {
	ctx, a, held := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), held)
	scope := scopeKey(fieldValueScope(held.Coverage.Scope))
	// The active extractor has captured 11, but the published coverage is 9.
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='9' WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	for _, base := range []int64{11, 12} {
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		after := TableSnapshot{TableUUID: held.Coverage.Source.TableUUID, SnapshotID: base + 1, maintenanceContent: maintenanceContentVersion}
		job := MaintenanceJob{Collection: fieldValueScope(held.Coverage.Scope), Base: MaintenanceBase{after.TableUUID, base}}
		if err = a.carryMaintenanceCoverage(ctx, tx, job, &after); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	capture := func() FieldValueCut {
		cut, err := a.CaptureFieldValueCut(ctx, held.Coverage.Scope, func(context.Context, string) (TableSnapshot, error) { return held.Snapshot, nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.ReleaseFieldValueCut(context.Background(), cut) })
		return cut
	}
	raw := TableSnapshot{TableUUID: held.Coverage.Source.TableUUID, SnapshotID: 13}
	if capture().coversRaw(raw) {
		t.Fatal("lagging coverage promoted")
	}
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='11' WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if !capture().coversRaw(raw) {
		t.Fatal("late exact-source publication lost certified chain")
	}
}
