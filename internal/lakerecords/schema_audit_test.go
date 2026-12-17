package lakerecords

import (
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestSchemaAuditClassificationPreservesConcurrentNotification(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s := &SchemaSource{reader: &QueryReader{admission: a}, workLease: defaultSchemaStepTimeout + schemaLeaseFinishMargin}
	if _, err := s.AdoptRefresh(ctx, "", 16); err != nil {
		t.Fatal(err)
	}
	finish := func(w schemacatalog.RefreshWork) {
		t.Helper()
		if err := s.FinishRefresh(ctx, w, true, 0); err != nil {
			t.Fatal(err)
		}
	}
	w, ok, err := s.ClaimRefresh(ctx, true)
	if err != nil || !ok || w.Audit {
		t.Fatal("dirty fallback mislabeled audit", w, ok, err)
	}
	finish(w)
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.schema_work SET audit_at='-infinity' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	w, ok, err = s.ClaimRefresh(ctx, false)
	if err != nil || !ok || !w.Audit {
		t.Fatal("idle fallback missed audit", w, ok, err)
	}
	// A real write can commit after catalog observation but before the cheap
	// audit finishes. Completing that audit must leave the new dirty work due.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.requestSchemaRefresh(ctx, tx, scopeKey(fieldValueScope(cut.Coverage.Scope))); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	finish(w)
	next, ok, err := s.ClaimRefresh(ctx, true)
	if err != nil || !ok || next.Audit || next.Version <= w.Version {
		t.Fatal("audit acknowledged newer mutation", next, ok, err)
	}
}
