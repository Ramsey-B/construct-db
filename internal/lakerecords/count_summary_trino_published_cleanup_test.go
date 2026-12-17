package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestTrinoSummaryPublishedCleanupRejectsUnpublished(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "published-cleanup-guard")
	if err != nil {
		t.Fatal(err)
	}
	spy := &cleanupCatalogSpy{}
	if _, err = a.AdvanceTrinoSummaryPublishedCleanup(ctx, s.ID, spy, nil); !errors.Is(err, ErrConflict) || spy.inspect+spy.purge != 0 {
		t.Fatal("unpublished admission reached scratch deletion", err)
	}
}

// Models an upgrade's already-finished host row, not a publication proof.
// Only queue selection is exercised; no catalog or deletion is involved.
func TestTrinoSummaryPublishedCleanupBackfill(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "old-completed-host")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='published',host_done=true WHERE namespace=$1 AND id=$2`, a.namespace, s.ID); err != nil {
		t.Fatal(err)
	}
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, Lease: time.Second}}
	if worked, e := h.RunNext(ctx); e != nil || !worked {
		t.Fatal("old published work not automatically requeued", worked, e)
	}
	claim, err := h.claim(ctx)
	if err != nil || claim.ID != s.ID {
		t.Fatal(claim, err)
	}
	if err = h.finish(ctx, claim, true, 0); err != nil {
		t.Fatal(err)
	}
	if worked, e := h.RunNext(ctx); e != nil || worked {
		t.Fatal("finished scratch cleanup backfilled again", worked, e)
	}
	if _, err = h.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("finished maintenance remained queued", err)
	}
}

func qualifyTrinoPublishedScratchCleanup(t *testing.T, ctx context.Context, a *Admission, plan TrinoSummaryPlan, client *trino.Client, tablesURL string, faults bool) {
	t.Helper()
	pub, err := a.trinoSummaryPublication(ctx, a.control, plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := a.TrinoSummaryAdmission(ctx, plan.Admission)
	if err != nil {
		t.Fatal(err)
	}
	if admitted.Cleaned != admitted.Captured {
		spy := &cleanupCatalogSpy{}
		if _, e := a.AdvanceTrinoSummaryPublishedCleanup(ctx, plan.Admission, spy, nil); !errors.Is(e, ErrConflict) || spy.inspect+spy.purge != 0 {
			t.Fatal("scratch cleanup preceded source release", e)
		}
	}
	for n := 0; n < 8; n++ {
		s, e := a.ReleaseTrinoSummarySourceHolds(ctx, plan.ID, 128)
		if e != nil {
			t.Fatal(e)
		}
		if s.Captured == s.Cleaned {
			break
		}
	}
	catalog, err := trino.RESTSummaryOutputCatalog(http.DefaultClient, tablesURL)
	if err != nil {
		t.Fatal(err)
	}
	lost := &lostOutputPurgeReply{SummaryOutputCatalog: catalog, lost: !faults}
	physical := newTrinoPhysicalReclamation(t, ctx, tablesURL, pub)
	lost.beforePurge = func(out trino.SummaryOwnedOutput, id string) {
		q, e := a.trinoSummaryRetirement(ctx, a.control, plan.Admission)
		if e != nil || q.Phase != 4 || q.Admission.State != "published" {
			t.Fatal("deletion before complete job quiescence", q, e)
		}
		if out.Table.Table == pub.ValuesTable || out.Table.Table == pub.FieldsTable {
			t.Fatal("serving table treated as scratch")
		}
		if physical != nil {
			physical.capture(out, id)
		}
	}
	// Fail ownership COMMIT, then lose the first actual purge reply, then fail
	// progress COMMIT. Recovery must preserve durable ownership throughout.
	fault := "scratch_reject_" + a.namespace
	drop := func(ctx context.Context) error {
		_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_output_cleanup; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	install := func(condition string) {
		t.Helper()
		_, e := a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'published scratch commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_output_cleanup DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND NEW.admission='"+plan.Admission+"' AND "+condition+") EXECUTE FUNCTION lake_admission."+fault+"()")
		if e != nil {
			t.Fatal(e)
		}
	}
	if faults {
		install("NEW.table_uuid<>OLD.table_uuid")
		t.Cleanup(func() {
			c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = drop(c)
		})
	}
	faultStage := 0
	finished := false
	for turn := 0; turn < 64; turn++ {
		restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
		before, _ := a.trinoSummaryOutputCleanup(ctx, plan.Admission)
		done, e := restarted.AdvanceTrinoSummaryPublishedCleanup(ctx, plan.Admission, lost, client.Terminal)
		after, readErr := a.trinoSummaryOutputCleanup(ctx, plan.Admission)
		if readErr != nil && !errors.Is(readErr, sql.ErrNoRows) {
			t.Fatal(readErr)
		}
		if after.Checked-before.Checked > 1 {
			t.Fatal("unbounded scratch deletion", before, after)
		}
		if e != nil && faults && faultStage < 3 {
			switch faultStage {
			case 0:
				if !strings.Contains(e.Error(), "published scratch commit fault") || len(lost.outputs) != 0 || after.tableUUID != "" {
					t.Fatal("purge preceded durable ownership", e)
				}
				if err = drop(ctx); err != nil {
					t.Fatal(err)
				}
				install("NEW.checked>OLD.checked")
			case 1:
				if !errors.Is(e, ErrUnknown) || !lost.lost || after.tableUUID == "" || after.Checked != 0 {
					t.Fatal("native lost reply not preserved", after, e)
				}
			case 2:
				if !strings.Contains(e.Error(), "published scratch commit fault") || after.tableUUID == "" || after.Checked != 0 {
					t.Fatal("failed progress commit lost checkpoint", after, e)
				}
				if err = drop(ctx); err != nil {
					t.Fatal(err)
				}
			}
			faultStage++
			continue
		}
		if e != nil {
			t.Fatal(e)
		}
		if done {
			finished = true
			break
		}
	}
	if !finished || (faults && faultStage != 3) {
		t.Fatal("scratch cleanup/fault coverage incomplete", finished, faultStage)
	}
	state, err := a.trinoSummaryOutputCleanup(ctx, plan.Admission)
	var batches int64
	if err != nil {
		t.Fatal(err)
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2`, a.namespace, plan.ID).Scan(&batches); err != nil || state.Checked != 2+3*batches || state.Checked != int64(len(lost.outputs)) {
		t.Fatal("incomplete published scratch deletion", state, batches, len(lost.outputs), err)
	}
	for _, out := range lost.outputs {
		if _, err = catalog.Inspect(ctx, out); !errors.Is(err, trino.ErrSummaryTableAbsent) {
			t.Fatal("scratch survived", out, err)
		}
	}
	if _, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, plan.ID, plan.Binding, time.Second); !errors.Is(err, trino.ErrSummaryFence) {
		t.Fatal("cleanup did not fence old execution", err)
	}
	spy := &cleanupCatalogSpy{}
	if done, e := a.AdvanceTrinoSummaryPublishedCleanup(ctx, plan.Admission, spy, nil); e != nil || !done || spy.inspect+spy.purge != 0 {
		t.Fatal("completed scratch cleanup repeated catalog IO", done, e)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, plan.Admission); !errors.Is(err, ErrConflict) {
		t.Fatal("scratch cleanup authorized serving retirement", err)
	}
	if physical != nil {
		physical.verify()
	}
	t.Logf("published_scratch_cleanup targets=%d faults=%v restart_each_turn=true serving_tables_preserved=true fixture=%s", state.Checked, faults, a.namespace)
}
