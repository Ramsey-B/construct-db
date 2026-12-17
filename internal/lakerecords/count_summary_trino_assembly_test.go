package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type assemblyLostReply struct {
	client *trino.Client
	lose   bool
	writes int
}

func (c *assemblyLostReply) QueryObserved(ctx context.Context, statement string, observe func(string) error) (trino.Result, error) {
	if !strings.HasPrefix(statement, "CREATE TABLE ") && !strings.HasPrefix(statement, "INSERT INTO ") {
		return trino.Result{}, ErrEvidence
	}
	c.writes++
	r, err := c.client.QueryObserved(ctx, statement, observe)
	if err == nil && c.lose {
		c.lose = false
		return r, ErrUnknown
	}
	return r, err
}

// Extends the real >4-MiB scope fixture: two independently computed batches,
// immutable first output then append, both kinds of lost reply, checkpoint
// COMMIT rollback, fresh-worker recovery and exact full-generation comparison.
func qualifyTrinoSummaryAssembly(t *testing.T, ctx context.Context, a *Admission, plan TrinoSummaryPlan, client *trino.Client, tablesURL string) {
	t.Helper()
	query := func(sql string) trino.Result {
		t.Helper()
		r, err := client.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		return r
	}
	var steps []TrinoSummaryAssemblyStep
	var firstFiles [2][][]json.RawMessage
	var final TrinoSummaryAssembly
	for after := int64(0); after < 2; after++ {
		batch, err := a.trinoSummaryBatch(ctx, a.control, plan.ID, after)
		if err != nil {
			t.Fatal(err)
		}
		counts, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, batch.ID, batch.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		recover, err := trino.RESTSummaryRecovery(&http.Client{Timeout: 10 * time.Second}, tablesURL, batch.Stage)
		if err != nil {
			t.Fatal(err)
		}
		if after == 0 {
			next, err := a.trinoSummaryBatch(ctx, a.control, plan.ID, 1)
			if err != nil {
				t.Fatal(err)
			}
			nextCounts, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, next.ID, next.Binding, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			nextRecovery, err := trino.RESTSummaryRecovery(&http.Client{Timeout: 10 * time.Second}, tablesURL, next.Stage)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.BeginTrinoSummaryAssemblyStep(ctx, plan.ID, 1, nextCounts, nextRecovery); !errors.Is(err, ErrConflict) {
				t.Fatal("skipped assembly prefix", err)
			}
			if err = nextCounts.Release(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if after == 0 {
			fault := "assembly_enroll_" + a.namespace
			if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected assembly enrollment failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER INSERT ON lake_admission.trino_summary_assembly_steps DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
				t.Fatal(err)
			}
			drop := func(ctx context.Context) error {
				_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_assembly_steps; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
				return e
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = drop(ctx)
			})
			failed, e := a.BeginTrinoSummaryAssemblyStep(ctx, plan.ID, after, counts, recover)
			if e == nil || !strings.Contains(e.Error(), "injected assembly enrollment failure") {
				t.Fatal("enrollment fault missing", e)
			}
			var jobs int
			if e = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2`, a.namespace, failed.ID).Scan(&jobs); e != nil || jobs != 0 {
				t.Fatal("failed enrollment leaked executable job", jobs, e)
			}
			if err = drop(ctx); err != nil {
				t.Fatal(err)
			}
		}
		var enrolled [2]TrinoSummaryAssemblyStep
		var failures [2]error
		var wg sync.WaitGroup
		for i := range enrolled {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				enrolled[i], failures[i] = a.BeginTrinoSummaryAssemblyStep(ctx, plan.ID, after, counts, recover)
			}(i)
		}
		wg.Wait()
		if failures[0] != nil || failures[1] != nil || !reflect.DeepEqual(enrolled[0], enrolled[1]) {
			t.Fatal("concurrent assembly enrollment diverged", failures)
		}
		step := enrolled[0]
		err = failures[0]
		if err != nil {
			t.Fatal(err)
		}
		if err = counts.Release(ctx); err != nil {
			t.Fatal(err)
		}
		wire, _ := json.Marshal(step)
		if len(wire) > 4096 {
			t.Fatal("assembly job unexpectedly large", len(wire))
		}
		steps = append(steps, step)
		journal, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, step.ID, step.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		catalog, err := trino.RESTSummaryAssemblyCatalog(&http.Client{Timeout: 10 * time.Second}, tablesURL, step.Input)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = a.CompleteTrinoSummaryAssemblyStep(ctx, plan.ID, after, journal); !errors.Is(err, trino.ErrSummaryFence) {
			t.Fatal("unexecuted batch completed", err)
		}
		transport := &assemblyLostReply{client: client, lose: true}
		if _, err = trino.StageSummaryAssembly(ctx, transport, journal, step.Input, catalog); !errors.Is(err, ErrUnknown) {
			t.Fatal("reply loss not injected", err)
		}
		if _, err = a.CompleteTrinoSummaryAssemblyStep(ctx, plan.ID, after, journal); !errors.Is(err, trino.ErrSummaryFence) {
			t.Fatal("half-written pair completed", err)
		}
		if err = journal.Release(ctx); err != nil {
			t.Fatal(err)
		}
		stale := journal
		journal, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, step.ID, step.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = trino.StageSummaryAssembly(ctx, transport, stale, step.Input, catalog); !errors.Is(err, trino.ErrSummaryFence) {
			t.Fatal("stale worker appended", err)
		}
		results, err := trino.StageSummaryAssembly(ctx, transport, journal, step.Input, catalog)
		if err != nil || len(results) != 2 || transport.writes != 2 {
			t.Fatal("lost reply duplicated assembly", results, transport.writes, err)
		}
		if _, err = trino.StageSummaryAssembly(ctx, transport, journal, step.Input, catalog); err != nil || transport.writes != 2 {
			t.Fatal("completed replay submitted writes", err)
		}
		if after == 1 {
			fault := "assembly_reject_" + a.namespace
			if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected assembly commit failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_assemblies DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
				t.Fatal(err)
			}
			drop := func(ctx context.Context) error {
				_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_assemblies; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
				return e
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = drop(ctx)
			})
			if _, err = a.CompleteTrinoSummaryAssemblyStep(ctx, plan.ID, after, journal); err == nil || !strings.Contains(err.Error(), "injected assembly commit failure") {
				t.Fatal("checkpoint fault missing", err)
			}
			state, e := a.TrinoSummaryAssembly(ctx, plan.ID)
			if e != nil || state.Cuts != 1 || state.Complete {
				t.Fatal("failed commit advanced checkpoint", state, e)
			}
			if err = drop(ctx); err != nil {
				t.Fatal(err)
			}
			a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
			replay, e := a.BeginTrinoSummaryAssemblyStep(ctx, plan.ID, after, nil, nil)
			if e != nil || !reflect.DeepEqual(replay, step) {
				t.Fatal("restart changed pending step", e)
			}
			if _, err = trino.StageSummaryAssembly(ctx, transport, journal, replay.Input, catalog); err != nil || transport.writes != 2 {
				t.Fatal("checkpoint retry repeated INSERT", err)
			}
		}
		final, err = a.CompleteTrinoSummaryAssemblyStep(ctx, plan.ID, after, journal)
		if err != nil || final.Cuts != after+1 || final.Complete != (after == 1) {
			t.Fatal(final, err)
		}
		if err = journal.Release(ctx); err != nil {
			t.Fatal(err)
		}
		for i, o := range final.Outputs {
			files := query("SELECT file_path FROM lake." + a.namespace + ".\"" + o.Table.Table + "$files\"").Rows
			if after == 0 {
				firstFiles[i] = files
			} else {
				if len(firstFiles[i]) == 0 || len(files) <= len(firstFiles[i]) {
					t.Fatal("append did not retain/add data files", files)
				}
				for _, want := range firstFiles[i] {
					found := false
					for _, row := range files {
						if reflect.DeepEqual(row, want) {
							found = true
						}
					}
					if !found {
						t.Fatal("earlier output file rewritten", want)
					}
				}
			}
		}
		if _, err = a.CountSummaryProjection(ctx, batch.Input.Tenant); err == nil {
			t.Fatal("private assembly exposed")
		}
	}
	if final.Sources != 513 || final.Outputs[0].Rows != 4 || final.Outputs[1].Rows != 2 {
		t.Fatal("full generation lost data", final)
	}
	for i, o := range final.Outputs {
		var inputs []string
		for _, step := range steps {
			s := step.Input.Sources[i]
			inputs = append(inputs, "SELECT * FROM lake."+a.namespace+"."+s.Table.Table+" FOR VERSION AS OF "+fmtSnapshot(s.Commit.SnapshotID))
		}
		expected := strings.Join(inputs, " UNION ALL ")
		actual := "SELECT * FROM lake." + a.namespace + "." + o.Table.Table + " FOR VERSION AS OF " + fmtSnapshot(o.Commit.SnapshotID)
		r := query("SELECT count(*) FROM ((" + actual + " EXCEPT ALL (" + expected + ")) UNION ALL ((" + expected + ") EXCEPT ALL " + actual + ")) difference")
		if !reflect.DeepEqual(r.Rows, [][]json.RawMessage{{json.RawMessage("0")}}) {
			t.Fatal("assembly mismatch", i, r)
		}
	}
	// Historical step replay is independent of the now-advanced output head.
	first := steps[0]
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, first.ID, first.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := trino.RESTSummaryAssemblyCatalog(http.DefaultClient, tablesURL, first.Input)
	if err != nil {
		t.Fatal(err)
	}
	transport := &assemblyLostReply{client: client}
	if _, err = trino.StageSummaryAssembly(ctx, transport, j, first.Input, catalog); err != nil || transport.writes != 0 {
		t.Fatal("historical replay changed output", err)
	}
	if _, err = a.CompleteTrinoSummaryAssemblyStep(ctx, plan.ID, 0, j); err != nil {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	var holds int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, plan.Admission).Scan(&holds); err != nil || holds != 513 {
		t.Fatal("assembly released source holds", holds, err)
	}
	t.Logf("assembly batches=2 cuts=%d sources=%d values=%d fields=%d CTAS=2 INSERT=2 lost_create_and_insert_recovered=true commit_rollback=true stale_worker_rejected=true exact_set_difference=0 previous_files_retained=true fixture=%s", final.Cuts, final.Sources, final.Outputs[0].Rows, final.Outputs[1].Rows, a.namespace)
}
