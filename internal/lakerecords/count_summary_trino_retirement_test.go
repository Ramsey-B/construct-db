package lakerecords

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type retirementNoIdentity struct{}

func (retirementNoIdentity) QueryObserved(context.Context, string, func(string) error) (trino.Result, error) {
	return trino.Result{}, ErrUnknown
}

func TestTrinoSummaryRetirementUnknownHolds(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "retire-unknown")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	job, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = trino.StageSummaryScope(ctx, retirementNoIdentity{}, j, job.Input, job.Table, func(context.Context, trino.TableName, string) (trino.Result, error) {
		return trino.Result{}, ErrUnknown
	}); !errors.Is(err, ErrUnknown) {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	state, err := a.AdvanceTrinoSummaryRetirement(ctx, s.ID, nil)
	if !errors.Is(err, trino.ErrSummaryUnknown) || state.Phase != 0 || state.Admission.Cleaned != 0 {
		t.Fatal(state, err)
	}
	var holds int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, s.ID).Scan(&holds); err != nil || holds != 1 {
		t.Fatal("unknown attempt lost protection", holds, err)
	}
}

func TestTrinoSummaryRetirementUnsubmitted(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "retire-unsubmitted")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	job, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); !errors.Is(err, ErrConflict) {
		t.Fatal("retirement reenrolled scope", err)
	}
	if _, err = a.BeginTrinoSummaryPlan(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("retirement enrolled plan", err)
	}
	state := drainTrinoRetirement(t, ctx, a, s.ID, nil)
	if state.Admission.Cleaned != 1 {
		t.Fatal(state)
	}
	if err = j.Renew(ctx, time.Minute); !errors.Is(err, trino.ErrSummaryFence) {
		t.Fatal("retired worker renewed", err)
	}
}

func drainTrinoRetirement(t *testing.T, ctx context.Context, a *Admission, id string, terminal trino.TerminalQueryLookup) TrinoSummaryRetirement {
	t.Helper()
	var state TrinoSummaryRetirement
	for turn := 0; turn < 24; turn++ {
		// Restart the admission object every turn; all progress lives in control.
		a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
		var err error
		state, err = a.AdvanceTrinoSummaryRetirement(ctx, id, terminal)
		if err != nil {
			t.Fatal(err)
		}
		if state.Admission.State == "retired" {
			var holds int
			if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, id).Scan(&holds); err != nil || holds != 0 {
				t.Fatal("retired holds remain", holds, err)
			}
			return state
		}
	}
	t.Fatal("retirement did not finish", state)
	return state
}

// Actual Trino failure and lost committed CTAS response. Unlike the component
// controls, terminal states here come from the pinned coordinator HTTP endpoint.
func TestTrinoSummaryRetirementLiveTerminal(t *testing.T) {
	testTrinoSummaryRetirementLiveTerminal(t, false)
}

func TestTrinoSummaryHostCleanupLive(t *testing.T) {
	if os.Getenv("COUNT_TASK_CATALOG_ENDPOINT") == "" {
		t.Skip("local REST catalog required")
	}
	testTrinoSummaryRetirementLiveTerminal(t, true)
}

func testTrinoSummaryRetirementLiveTerminal(t *testing.T, autonomousCleanup bool) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("local Trino required")
	}
	for _, committed := range []bool{false, true} {
		name := "FailedWrite"
		if committed {
			name = "LostCommittedReply"
		}
		t.Run(name, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t, 60*time.Second)
			client, err := trino.New(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = client.Query(ctx, "CREATE SCHEMA lake."+a.namespace); err != nil {
				t.Fatal(err)
			}
			s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "retire-terminal")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
				t.Fatal(err)
			}
			catalog := "missing_control_catalog"
			if committed {
				catalog = "control"
			}
			job, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, catalog)
			if err != nil {
				t.Fatal(err)
			}
			j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			transport := &lostTrinoSummaryReply{client: client, lose: committed}
			recover := func(context.Context, trino.TableName, string) (trino.Result, error) {
				t.Fatal("unexpected catalog recovery before retirement")
				return trino.Result{}, ErrUnknown
			}
			if _, err = trino.StageSummaryScope(ctx, transport, j, job.Input, job.Table, recover); err == nil {
				t.Fatal("expected failed/unknown write")
			}
			var queryID string
			if err = a.control.QueryRowContext(ctx, `SELECT query_id FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND ordinal=0`, a.namespace, job.ID).Scan(&queryID); err != nil || queryID == "" {
				t.Fatal("query identity missing", err)
			}
			proof, err := client.Terminal(ctx, queryID)
			if err != nil || !proof.Valid(queryID) {
				t.Fatal(proof, err)
			}
			if committed && proof.State != "FINISHED" || !committed && proof.State != "FAILED" {
				t.Fatal(proof)
			}
			if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
				t.Fatal(err)
			}
			if autonomousCleanup {
				qualifyTrinoSummaryHostCleanup(t, ctx, a, s.ID, job.Table, committed)
				return
			}
			state := drainTrinoRetirement(t, ctx, a, s.ID, client.Terminal)
			if _, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute); !errors.Is(err, trino.ErrSummaryFence) {
				t.Fatal("retired job revived", err)
			}
			if committed {
				r, e := client.Query(ctx, "SELECT count(*) FROM lake."+a.namespace+"."+job.Table.Table)
				if e != nil || len(r.Rows) != 1 || string(r.Rows[0][0]) != "1" {
					t.Fatal("retirement deleted committed private output", r, e)
				}
			}
			t.Logf("terminal=%s final=%v retry=%s holds_released=%d retired_worker_fenced=true committed_output_retained=%v fixture=%s", proof.State, proof.Final, proof.RetryPolicy, state.Admission.Cleaned, committed, a.namespace)
		})
	}
}

func qualifyTrinoSummaryRetirement(t *testing.T, ctx context.Context, a *Admission, plan TrinoSummaryPlan) {
	t.Helper()
	admission, err := a.TrinoSummaryAdmission(ctx, plan.Admission)
	if err != nil {
		t.Fatal(err)
	}
	currentServing, err := a.CountSummaryProjection(ctx, admission.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	servingPlan, err := a.TrinoSummaryPlan(ctx, currentServing.Projection.SourceSet.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, servingPlan.Admission); !errors.Is(err, ErrConflict) {
		t.Fatal("published generation entered retirement", err)
	}
	if _, err := a.BeginTrinoSummaryRetirement(ctx, plan.Admission); err != nil {
		t.Fatal(err)
	}
	var state TrinoSummaryRetirement
	for n := 0; n < 16; n++ {
		var err error
		state, err = a.AdvanceTrinoSummaryRetirement(ctx, plan.Admission, nil)
		if err != nil {
			t.Fatal(err)
		}
		if state.Phase == 4 {
			break
		}
	}
	if state.Phase != 4 || state.Admission.Cleaned != 0 {
		t.Fatal("jobs not quiesced before release", state)
	}
	// Release and cursor must roll back together on failed COMMIT.
	fault := "retire_hold_" + a.namespace
	if _, err := a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'retirement hold fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_admissions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND NEW.cleaned>OLD.cleaned) EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	drop := func(ctx context.Context) error {
		_, err := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_admissions; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return err
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = drop(ctx)
	})
	if _, err := a.AdvanceTrinoSummaryRetirement(ctx, plan.Admission, nil); err == nil {
		t.Fatal("missing retired release COMMIT fault")
	}
	if err := drop(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := a.TrinoSummaryAdmission(ctx, plan.Admission)
	if err != nil || current.Cleaned != 0 {
		t.Fatal("failed cleanup advanced", current, err)
	}
	pages := 0
	for ; pages < 6 && state.Admission.State != "retired"; pages++ {
		before := state.Admission.Cleaned
		restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
		state, err = restarted.AdvanceTrinoSummaryRetirement(ctx, plan.Admission, nil)
		if err != nil || state.Admission.Cleaned-before > 128 {
			t.Fatal(state, err)
		}
	}
	if pages != 5 || state.Admission.Cleaned != 513 || state.Admission.State != "retired" {
		t.Fatal(pages, state)
	}
	if _, err = a.PublishTrinoSummaryAssembly(ctx, plan.ID, func(context.Context, trino.TableName, string) (trino.Result, error) {
		t.Fatal("retired publication reached catalog")
		return trino.Result{}, nil
	}); !errors.Is(err, ErrConflict) {
		t.Fatal("retired assembly published", err)
	}
	after, err := a.CountSummaryProjection(ctx, admission.Tenant)
	if err != nil || !reflect.DeepEqual(after, currentServing) {
		t.Fatal("retirement changed serving generation", err)
	}
	t.Logf("obsolete_generation_retired=true sources=513 cleanup_pages=5 phase_cursor_restart=true failed_cleanup_rollback=true fixture=%s", a.namespace)
}
