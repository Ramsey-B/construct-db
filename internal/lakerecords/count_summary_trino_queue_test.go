package lakerecords

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

func seedTrinoQueue(t *testing.T, ctx context.Context, a *Admission, tenant string) {
	t.Helper()
	if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, tenant); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoSummaryQueueControl(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	tenant := cut.Coverage.Tenant
	seedTrinoQueue(t, ctx, a, tenant)
	c := TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, ControlCatalog: "control", TablesURL: "http://local/tables", PageSize: 128, IdleDelay: time.Millisecond, ErrorDelay: time.Second, AutomaticEnrollment: true}
	h := &TrinoSummaryHost{c: c}
	w, ok, err := a.claimCountSummaryProjectionWork(ctx)
	if err != nil || !ok {
		t.Fatal(w, ok, err)
	}
	if err = h.activateQueue(ctx); !errors.Is(err, ErrConflict) {
		t.Fatal("activated over live legacy lease", err)
	}
	if err = a.releaseCountSummaryProjectionWork(ctx, w, 0); err != nil {
		t.Fatal(err)
	}
	if err = h.activateQueue(ctx); err != nil {
		t.Fatal(err)
	}
	if err = h.activateQueue(ctx); err != nil {
		t.Fatal("same-profile restart", err)
	}
	if _, _, err = a.claimCountSummaryProjectionWork(ctx); !errors.Is(err, ErrConflict) {
		t.Fatal("legacy publisher claimed after activation", err)
	}
	if err = a.CheckLegacyCountSummaryPublisher(ctx); !errors.Is(err, ErrConflict) {
		t.Fatal("legacy startup accepted", err)
	}
	tx, e := a.control.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = a.publishCountSummaryProjection(ctx, tx, "legacy_values", "legacy_fields", fieldvalue.CountSummaryProjection{})
	_ = tx.Rollback()
	if !errors.Is(e, ErrConflict) {
		t.Fatal("late legacy publication not fenced", e)
	}
	other := &TrinoSummaryHost{c: c}
	other.c.PageSize = 64
	if err = other.activateQueue(ctx); !errors.Is(err, ErrConflict) {
		t.Fatal("incompatible profile accepted", err)
	}
	due := func() {
		t.Helper()
		if _, e := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work SET ready_at='-infinity' WHERE namespace=$1`, a.namespace); e != nil {
			t.Fatal(e)
		}
	}
	step := func() {
		t.Helper()
		due()
		// Recreate the host every turn. No in-memory request/cursor authority.
		if worked, e := (&TrinoSummaryHost{c: c}).RunEnrollmentNext(ctx); e != nil || !worked {
			t.Fatal(worked, e)
		}
	}
	step()
	var first string
	if err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_admissions WHERE namespace=$1`, a.namespace).Scan(&first); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 3; n++ {
		step()
	}
	var n, completed int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admissions WHERE namespace=$1`, a.namespace).Scan(&n); err != nil || n != 1 {
		t.Fatal("restart duplicated admission", n, err)
	}
	if err = a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&completed); err != nil || completed != 0 {
		t.Fatal("enrollment acknowledged unpublished work", completed, err)
	}
	// Exercise only the queue state machine here; live tests prove publication.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='published' WHERE namespace=$1 AND id=$2`, a.namespace, first); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work SET requested=requested+1 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	step()
	if err = a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&completed); err != nil || completed != 1 {
		t.Fatal("completion swallowed newer writes", completed, err)
	}
	step()
	var second string
	if err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id<>$2`, a.namespace, first).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, second, 128); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET host_done=true WHERE namespace=$1 AND id=$2`, a.namespace, second); err != nil {
		t.Fatal(err)
	}
	step()
	step()
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admissions WHERE namespace=$1`, a.namespace).Scan(&n); err != nil || n != 3 {
		t.Fatal("abandoned request not re-enrolled", n, err)
	}
	if err = a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&completed); err != nil || completed != 1 {
		t.Fatal("abandonment acknowledged as success", completed, err)
	}
}

func TestTrinoSummaryQueuePublicationParity(t *testing.T) {
	testTrinoSummaryPublicationParity(t, true, true, true)
}

func TestTrinoSummaryQueueSavedRequestAndEmpty(t *testing.T) {
	ctx, a, _ := countControlFixture(t)
	tenant := "no-complete-occurrences"
	seedTrinoQueue(t, ctx, a, tenant)
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, ControlCatalog: "control", TablesURL: "http://local/tables", PageSize: 128, IdleDelay: time.Millisecond, ErrorDelay: time.Second, AutomaticEnrollment: true}}
	if err := h.activateQueue(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate process loss after saving the request but before Begin.
	w, ok, err := a.claimCountSummaryProjectionWorkFor(ctx, true)
	if err != nil || !ok {
		t.Fatal(w, ok, err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_queue_attempts(namespace,tenant,requested,request) VALUES($1,$2,1,'saved-before-begin')`, a.namespace, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work SET lease_until='-infinity',ready_at='-infinity' WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant); err != nil {
		t.Fatal(err)
	}
	if ok, err = h.RunEnrollmentNext(ctx); err != nil || !ok {
		t.Fatal(ok, err)
	}
	s, err := a.BeginTrinoSummaryAdmission(ctx, tenant, "lake", a.namespace, "saved-before-begin")
	if err != nil || s.Expected != 0 {
		t.Fatal(s, err)
	}
	var n int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admissions WHERE namespace=$1`, a.namespace).Scan(&n); err != nil || n != 1 {
		t.Fatal("saved request was not recovered", n, err)
	}
	if _, err = h.advance(ctx, trinoHostClaim{ID: s.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET host_done=true WHERE namespace=$1 AND id=$2`, a.namespace, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work SET ready_at='-infinity' WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant); err != nil {
		t.Fatal(err)
	}
	if ok, err = h.RunEnrollmentNext(ctx); err != nil || !ok {
		t.Fatal(ok, err)
	}
	var drained bool
	if err = a.control.QueryRowContext(ctx, `SELECT completed=requested FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&drained); err != nil || !drained {
		t.Fatal("empty no-op spins forever", drained, err)
	}
	if _, err = a.CountSummaryProjection(ctx, tenant); err == nil {
		t.Fatal("no-op invented an empty query result")
	}
}
