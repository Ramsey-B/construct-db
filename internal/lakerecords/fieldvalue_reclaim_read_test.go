package lakerecords

import (
	"context"
	"errors"
	"testing"
)

// Expiration must not pause reads of the exact cuts already retained in its
// frozen proof. Exercise the actual capture and Trino enrollment transactions,
// not a substituted visibility/queue result.
func TestFieldValueReclaimAdmitsOnlyFrozenReads(t *testing.T) {
	ctx, a, original := countControlFixture(t)
	table, uuid := original.Table, original.Snapshot.TableUUID
	gen, protected, err := a.freezeFieldValueReclaim(ctx, table, true)
	if err != nil || len(protected) != 1 || protected[0].SnapshotID != original.Snapshot.SnapshotID {
		t.Fatal("freeze", gen, protected, err)
	}
	// Fresh process, no planner cache or active job is needed for this proof.
	a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
	loads := 0
	load := func(context.Context, string) (TableSnapshot, error) {
		loads++
		if pins, err := a.fieldMetadataPins(ctx, table); err != nil || !pins[""] {
			t.Fatal("unresolved capture must defer metadata rotation", pins, err)
		}
		s := original.Snapshot
		s.SnapshotID = 25 // Catalog can advance while the old cut stays retained.
		return s, nil
	}
	cut, err := a.CaptureFieldValueCut(ctx, original.Coverage.Scope, load)
	if err != nil || cut.Snapshot.SnapshotID != original.Snapshot.SnapshotID || loads != 1 {
		t.Fatal("retained reader paused", cut, loads, err)
	}
	if pins, err := a.fieldMetadataPins(ctx, table); err != nil || !pins[cut.Snapshot.MetadataLocation] {
		t.Fatal("missing protected field metadata location", pins, err)
	}
	if _, err = a.beginFieldValueWrite(ctx, table); !errors.Is(err, ErrBackpressure) {
		t.Fatal("reader admission removed writer fence", err)
	}
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fieldvalue", "frozen-read")
	if err != nil {
		t.Fatal(err)
	}
	if s, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil || s.State != "sealed" {
		t.Fatal("retained summary enrollment paused", s, err)
	}
	if err = a.UseFieldValueCut(ctx, cut, func(context.Context, TableSnapshot) error { return nil }); err != nil {
		t.Fatal("retained read execution paused", err)
	}
	// A generation mismatch, unknown physical cut or changed UUID cannot borrow
	// the frozen authority, even though the coverage descriptor is complete.
	unprotected, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fieldvalue", "unprotected-read")
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []struct{ name, sql string }{
		{"generation", `UPDATE lake_admission.field_value_reclaim_protections SET generation=generation+1 WHERE namespace=$1`},
		{"snapshot", `UPDATE lake_admission.field_value_reclaim_protections SET snapshot='999' WHERE namespace=$1`},
		{"uuid", `UPDATE lake_admission.field_value_reclaim_protections SET table_uuid='other' WHERE namespace=$1`},
	} {
		t.Run(change.name, func(t *testing.T) {
			if _, err := a.control.ExecContext(ctx, change.sql, a.namespace); err != nil {
				t.Fatal(err)
			}
			before := loads
			if _, err := a.CaptureFieldValueCut(ctx, original.Coverage.Scope, load); !errors.Is(err, ErrBackpressure) || loads != before {
				t.Fatal("unretained native read admitted", loads, before, err)
			}
			if _, err := a.AppendTrinoSummaryAdmission(ctx, unprotected.ID, 0, []FieldValueCut{cut}); !errors.Is(err, ErrBackpressure) {
				t.Fatal("unretained summary source admitted", err)
			}
			if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_reclaim_protections SET generation=$2,table_uuid=$3,snapshot=$4 WHERE namespace=$1`, a.namespace, gen, uuid, fmtSnapshot(original.Snapshot.SnapshotID)); err != nil {
				t.Fatal(err)
			}
		})
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, unprotected.ID, 128); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseFieldValueCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	a.unfreezeFieldValueReclaim(table, gen, false)
	// A stale protection is powerless after the fence changes generation.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='expiring',reclaim_generation=reclaim_generation+1 WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
		t.Fatal(err)
	}
	if _, err = a.CaptureFieldValueCut(ctx, original.Coverage.Scope, load); !errors.Is(err, ErrBackpressure) {
		t.Fatal("old fence authorized new expiration", err)
	}
}
