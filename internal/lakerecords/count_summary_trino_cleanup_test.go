package lakerecords

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type cleanupCatalogSpy struct {
	inspect, purge int
	absent, lose   bool
	output         trino.SummaryOwnedOutput
}

func (c *cleanupCatalogSpy) Inspect(_ context.Context, out trino.SummaryOwnedOutput) (trino.SummaryTableCommit, error) {
	c.inspect++
	c.output = out
	if c.absent {
		return trino.SummaryTableCommit{}, trino.ErrSummaryTableAbsent
	}
	return trino.SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1}, nil
}
func (c *cleanupCatalogSpy) Purge(_ context.Context, out trino.SummaryOwnedOutput, id string) error {
	if out != c.output || id != "00000000-0000-0000-0000-000000000001" {
		return ErrEvidence
	}
	c.purge++
	if !c.absent && c.lose {
		c.absent = true
		return ErrUnknown
	}
	c.absent = true
	return nil
}

func TestTrinoSummaryOutputCleanupControl(t *testing.T) {
	for _, mode := range []string{"lost_reply", "proof_commit", "cursor_commit", "uncreated"} {
		t.Run(mode, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t)
			s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "cleanup")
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
			spy := &cleanupCatalogSpy{lose: mode == "lost_reply", absent: mode == "uncreated"}
			if _, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, s.ID, spy); err == nil || spy.inspect != 0 || spy.purge != 0 {
				t.Fatal("active admission cleanup", err)
			}
			if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
				t.Fatal(err)
			}
			if _, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, s.ID, spy); !errors.Is(err, ErrConflict) {
				t.Fatal("unquiesced admission cleanup", err)
			}
			drainTrinoRetirement(t, ctx, a, s.ID, nil)
			drop := func(context.Context) error { return nil }
			if mode == "proof_commit" || mode == "cursor_commit" {
				fault := "output_reject_" + a.namespace
				condition := "NEW.table_uuid<>OLD.table_uuid"
				if mode == "cursor_commit" {
					condition = "NEW.checked>OLD.checked"
				}
				_, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'output cleanup commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_output_cleanup DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND "+condition+") EXECUTE FUNCTION lake_admission."+fault+"()")
				if err != nil {
					t.Fatal(err)
				}
				drop = func(ctx context.Context) error {
					_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_output_cleanup; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
					return e
				}
				t.Cleanup(func() {
					c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = drop(c)
				})
			}
			_, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, s.ID, spy)
			if mode != "uncreated" && err == nil {
				t.Fatal("fault not exercised")
			}
			if mode == "uncreated" && err != nil {
				t.Fatal(err)
			}
			if mode == "proof_commit" && spy.purge != 0 {
				t.Fatal("destructive IO preceded committed ownership")
			}
			if err = drop(ctx); err != nil {
				t.Fatal(err)
			}
			state := drainTrinoOutputCleanup(t, ctx, a, s.ID, spy)
			if state.Checked != 1 || state.Phase != 4 {
				t.Fatal(state)
			}
			if spy.output.Table != job.Table || spy.output.Marker != trino.SummaryOwnerMarker(job.ID, job.Binding, 0) {
				t.Fatal("wrong derived authority", spy.output)
			}
			before := spy.inspect + spy.purge
			if _, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, s.ID, spy); err != nil || before != spy.inspect+spy.purge {
				t.Fatal("completed cursor performed IO", err)
			}
		})
	}
}

func drainTrinoOutputCleanup(t *testing.T, ctx context.Context, a *Admission, id string, catalog trino.SummaryOutputCatalog) TrinoSummaryOutputCleanup {
	t.Helper()
	var s TrinoSummaryOutputCleanup
	for n := 0; n < 32; n++ {
		restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
		before := s.Checked
		var err error
		s, err = restarted.AdvanceTrinoSummaryOutputCleanup(ctx, id, catalog)
		if err != nil || s.Checked-before > 1 {
			t.Fatal("bounded cleanup", s, err)
		}
		if s.Phase == 4 {
			return s
		}
	}
	t.Fatal("cleanup did not complete", s)
	return s
}

type concurrentCleanupCatalog struct {
	entered chan struct{}
	release chan struct{}
	purges  atomic.Int32
}

func (c *concurrentCleanupCatalog) Inspect(ctx context.Context, _ trino.SummaryOwnedOutput) (trino.SummaryTableCommit, error) {
	c.entered <- struct{}{}
	select {
	case <-ctx.Done():
		return trino.SummaryTableCommit{}, ctx.Err()
	case <-c.release:
		return trino.SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1}, nil
	}
}
func (c *concurrentCleanupCatalog) Purge(context.Context, trino.SummaryOwnedOutput, string) error {
	c.purges.Add(1)
	return nil
}

func TestTrinoSummaryOutputCleanupConcurrent(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "concurrent-cleanup")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	drainTrinoRetirement(t, ctx, a, s.ID, nil)
	catalog := &concurrentCleanupCatalog{entered: make(chan struct{}, 2), release: make(chan struct{})}
	failures := make(chan error, 2)
	for n := 0; n < 2; n++ {
		go func() { _, e := a.AdvanceTrinoSummaryOutputCleanup(ctx, s.ID, catalog); failures <- e }()
	}
	for n := 0; n < 2; n++ {
		select {
		case <-catalog.entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(catalog.release)
	conflicts := 0
	for n := 0; n < 2; n++ {
		e := <-failures
		if errors.Is(e, ErrConflict) {
			conflicts++
		} else if e != nil {
			t.Fatal(e)
		}
	}
	if conflicts != 1 || catalog.purges.Load() != 1 {
		t.Fatal("competing cursor ownership", conflicts, catalog.purges.Load())
	}
	state := drainTrinoOutputCleanup(t, ctx, a, s.ID, catalog)
	if state.Checked != 1 {
		t.Fatal("duplicate cursor advance", state)
	}
}

// Uses the existing >4MiB/513-source fixture after native execution and source
// retirement. Current and historical serving generations remain out of scope.
type lostOutputPurgeReply struct {
	trino.SummaryOutputCatalog
	lost        bool
	output      trino.SummaryOwnedOutput
	outputs     map[trino.TableName]trino.SummaryOwnedOutput
	beforePurge func(trino.SummaryOwnedOutput, string)
}

func (c *lostOutputPurgeReply) Purge(ctx context.Context, out trino.SummaryOwnedOutput, id string) error {
	if c.outputs == nil {
		c.outputs = map[trino.TableName]trino.SummaryOwnedOutput{}
	}
	if _, seen := c.outputs[out.Table]; !seen && c.beforePurge != nil {
		c.beforePurge(out, id)
	}
	c.outputs[out.Table] = out
	if err := c.SummaryOutputCatalog.Purge(ctx, out, id); err != nil {
		return err
	}
	if !c.lost {
		c.lost = true
		c.output = out
		return ErrUnknown
	}
	return nil
}

func qualifyTrinoSummaryOutputCleanup(t *testing.T, ctx context.Context, a *Admission, plan TrinoSummaryPlan, client *trino.Client, tablesURL string) {
	t.Helper()
	catalog, err := trino.RESTSummaryOutputCatalog(http.DefaultClient, tablesURL)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := a.TrinoSummaryAdmission(ctx, plan.Admission)
	if err != nil {
		t.Fatal(err)
	}
	current, err := a.CountSummaryProjection(ctx, admission.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	serving, err := a.TrinoSummaryPlan(ctx, current.Projection.SourceSet.ID)
	if err != nil {
		t.Fatal(err)
	}
	spy := &cleanupCatalogSpy{}
	if _, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, serving.Admission, spy); err == nil || spy.inspect+spy.purge != 0 {
		t.Fatal("published cleanup reached catalog", err)
	}
	servingSQL := "SELECT collection,field_id,keyed_records,occurrences FROM lake." + a.namespace + "." + current.FieldsTable + " ORDER BY collection,field_id"
	beforeRows, err := client.Query(ctx, servingSQL)
	if err != nil {
		t.Fatal(err)
	}
	var batchCount int64
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2`, a.namespace, plan.ID).Scan(&batchCount); err != nil {
		t.Fatal(err)
	}
	lost := &lostOutputPurgeReply{SummaryOutputCatalog: catalog}
	physical := newTrinoPhysicalReclamation(t, ctx, tablesURL, current)
	if physical != nil {
		lost.beforePurge = physical.capture
	}
	if _, err = a.AdvanceTrinoSummaryOutputCleanup(ctx, plan.Admission, lost); !errors.Is(err, ErrUnknown) || !lost.lost {
		t.Fatal("native purge reply loss not injected", err)
	}
	if _, err = catalog.Inspect(ctx, lost.output); !errors.Is(err, trino.ErrSummaryTableAbsent) {
		t.Fatal("native catalog did not remove table", err)
	}
	pending, err := a.trinoSummaryOutputCleanup(ctx, plan.Admission)
	if err != nil || pending.tableUUID == "" || pending.Checked != 0 {
		t.Fatal("lost purge lost ownership checkpoint", pending, err)
	}
	state := drainTrinoOutputCleanup(t, ctx, a, plan.Admission, lost)
	if state.Checked != 4+3*batchCount {
		t.Fatal("not all private outputs removed", state, batchCount)
	}
	if int64(len(lost.outputs)) != state.Checked {
		t.Fatal("missing output purge", len(lost.outputs), state.Checked)
	}
	for _, out := range lost.outputs {
		if _, err = catalog.Inspect(ctx, out); !errors.Is(err, trino.ErrSummaryTableAbsent) {
			t.Fatal("private output still registered", out.Table, err)
		}
	}
	if physical != nil {
		physical.verify()
	}
	result, err := client.Query(ctx, "SHOW TABLES FROM lake."+a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range result.Rows {
		if strings.Contains(string(row[0]), plan.ID[:52]) {
			t.Fatal("plan/assembly table survived", row)
		}
	}
	after, err := a.CountSummaryProjection(ctx, admission.Tenant)
	if err != nil || !reflect.DeepEqual(current, after) {
		t.Fatal("cleanup changed serving generation", err)
	}
	result, err = client.Query(ctx, servingSQL)
	if err != nil || !reflect.DeepEqual(beforeRows.Rows, result.Rows) {
		t.Fatal("serving data changed", result, err)
	}
	t.Logf("owned_output_cleanup targets=%d batches=%d one_target_per_turn=true restart=true lost_native_purge_reply=true serving_exact=true fixture=%s", state.Checked, batchCount, a.namespace)
}
