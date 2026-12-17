package lakerecords

import (
	"context"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestSchemaContentCoveragePropagation(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET schema_snapshot_id=7,
posting_table_name=derived_table_name,posting_table_uuid=derived_table_uuid,posting_snapshot=derived_snapshot
WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	cut, err := a.CaptureFieldValueCut(ctx, old.Coverage.Scope, func(context.Context, string) (TableSnapshot, error) { return old.Snapshot, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseFieldValueCut(context.Background(), cut)
	counts, err := a.CountSummaryProjectionSources(ctx, old.Coverage.Tenant)
	if err != nil || len(counts) != 1 || !reflect.DeepEqual(counts[0].Coverage, cut.Coverage) {
		t.Fatal("count source lost content binding", counts, err)
	}
	members, err := a.MembershipProjectionSources(ctx, old.Coverage.Tenant)
	if err != nil || len(members) != 1 || !reflect.DeepEqual(members[0].Coverage, cut.Coverage) {
		t.Fatal("membership source lost content binding", members, err)
	}
	c := fieldValueScope(old.Coverage.Scope)
	g := schemacatalog.Generation{Revision: 1, Profile: jsonprofile.Summary{Source: schemaSnapshotIdentity(c,
		TableSnapshot{TableUUID: cut.Coverage.Source.TableUUID, SnapshotID: 7})}}
	if cut.Coverage.Source.SchemaSnapshotID != 7 || !fieldValueSourceMatches(g, cut.Coverage) || fieldValueSourceMatches(g, old.Coverage) {
		t.Fatal("relationship binding confused physical and schema sources", cut.Coverage)
	}
	if err := a.UseFieldValueCut(ctx, old, func(context.Context, TableSnapshot) error { return nil }); err != nil {
		t.Fatal("metadata change revoked an old physical pin", err)
	}
}

func TestSchemaInventoryPhysicalIdentityWithContentAlias(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	c := fieldValueScope(old.Coverage.Scope)
	r := &QueryReader{admission: a}
	makeSnap := func(physical, logical int64) *schemaSnapshot {
		return &schemaSnapshot{reader: r, collection: c, cut: QueryCut{reader: r, tenant: c.TenantID,
			tables: map[string]TableSnapshot{c.CollectionID: {TableUUID: old.Coverage.Source.TableUUID, SnapshotID: physical, SchemaSnapshotID: logical}}}}
	}
	one, two := makeSnap(11, 7), makeSnap(12, 7)
	if one.Identity() != two.Identity() {
		t.Fatal("equivalent sources lost semantic identity")
	}
	first, err := one.beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	second, err := two.beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil || first.ID == second.ID || first.Identity == second.Identity {
		t.Fatal("physical rewrite reused old file inventory", first.ID, second.ID, err)
	}
	same, err := makeSnap(12, 0).beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil || same.ID != second.ID {
		t.Fatal("semantic binding changed physical inventory", same.ID, second.ID, err)
	}
}
