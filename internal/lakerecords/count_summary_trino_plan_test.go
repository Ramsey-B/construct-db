package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type plannedCutQuery struct {
	mu      sync.Mutex
	calls   int
	total   int64
	invalid bool
}

func TestTrinoSummaryBatchAdaptsStatementBudget(t *testing.T) {
	p := TrinoSummaryPlan{ID: strings.Repeat("a", 64), Input: trino.SummaryCutIndexInput{Namespace: "fixture", SourceRoot: strings.Repeat("b", 64), Count: 128, Scopes: trino.SummaryScopeCut{Table: trino.TableName{Catalog: "lake", Schema: "fixture", Table: "scopes"}, SnapshotID: 99}}, Table: trino.TableName{Catalog: "lake", Schema: "fixture", Table: "cuts"}}
	var cuts []trino.SummaryPhysicalCut
	for i := 1; i <= 128; i++ {
		cuts = append(cuts, trino.SummaryPhysicalCut{Ordinal: int64(i), Source: trino.SummarySource{Table: trino.TableName{Catalog: "lake", Schema: "fixture", Table: fmt.Sprintf("table_%03d", i)}, SnapshotID: 99}, TableUUID: "00000000-0000-0000-0000-000000000001", Collections: 1})
	}
	index := &trino.SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000002", SnapshotID: 100}
	first, err := makeTrinoSummaryBatch(p, strings.Repeat("x", 4096), index, 0, cuts)
	if err != nil || first.Through <= 0 || first.Through >= 128 || first.Collections != first.Through {
		t.Fatal(first.Through, err)
	}
	second, err := makeTrinoSummaryBatch(p, strings.Repeat("x", 4096), index, first.Through, cuts[first.Through:])
	if err != nil || second.Through != 128 || first.Collections+second.Collections != 128 {
		t.Fatal("suffix lost", second.Through, err)
	}
	t.Logf("long valid tenant: first_batch=%d second_batch=%d no cuts dropped", first.Through, second.Through-first.Through)
}

func (f *plannedCutQuery) QueryObserved(_ context.Context, statement string, _ func(string) error) (trino.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	m := regexp.MustCompile(`WHERE ordinal>([0-9]+) ORDER BY ordinal LIMIT ([0-9]+)$`).FindStringSubmatch(statement)
	if len(m) != 3 {
		return trino.Result{}, ErrEvidence
	}
	after, _ := strconv.ParseInt(m[1], 10, 64)
	limit, _ := strconv.ParseInt(m[2], 10, 64)
	var r trino.Result
	for n := after + 1; n <= min(f.total, after+limit); n++ {
		count := int64(1)
		if f.invalid && n == f.total {
			count = 2
		}
		var row []json.RawMessage
		for _, v := range []any{n, "lake", "fixture", fmt.Sprintf("generic_%04d", n), int64(9007199254740993), "00000000-0000-0000-0000-000000000001", count} {
			wire, _ := json.Marshal(v)
			row = append(row, wire)
		}
		r.Rows = append(r.Rows, row)
	}
	return r, nil
}

// Control-only transaction/replay fixture. Catalog/engine receipts are scripted
// here; the scope integration independently exercises actual Iceberg cut indexing.
func TestTrinoSummaryPlanPagingAndRollback(t *testing.T) {
	ctx, a, cut := countControlFixture(t, 90*time.Second)
	seedTrinoAdmissionCollections(t, ctx, a, cut, 256, 20)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "cut-plan")
	if err != nil {
		t.Fatal(err)
	}
	for turn := 0; s.State != "sealed" && turn < 4; turn++ {
		s, err = a.AdvanceTrinoSummaryAdmission(ctx, s.ID, func(context.Context, string) (TableSnapshot, error) { return cut.Snapshot, nil }, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	scope, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryPlan(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("uncommitted scope planned", err)
	}
	receipt := func(job string, count int64) {
		t.Helper()
		r := trino.Result{UpdateCount: &count, CatalogCommit: &trino.SummaryTableCommit{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 99}}
		wire, _ := json.Marshal(r)
		_, e := a.control.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_operations(namespace,job,ordinal,statement_hash,result) VALUES($1,$2,0,$3,$4)`, a.namespace, job, strings.Repeat("a", 64), wire)
		if e != nil {
			t.Fatal(e)
		}
	}
	receipt(scope.ID, 257)
	plan, err := a.BeginTrinoSummaryPlan(ctx, s.ID, 128)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryPlan(ctx, s.ID, 64); !errors.Is(err, ErrConflict) {
		t.Fatal("mutable page geometry", err)
	}
	engine := &plannedCutQuery{total: 257}
	if _, err = a.PlanTrinoSummaryBatch(ctx, plan.ID, 0, engine); !errors.Is(err, ErrConflict) || engine.calls != 0 {
		t.Fatal("uncommitted cut index planned", err)
	}
	receipt(plan.ID, 257)
	fault := "plan_reject_" + a.namespace
	if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected plan commit failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_plans DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	drop := func(ctx context.Context) error {
		_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_plans; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = drop(ctx)
	})
	failed, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, 0, engine)
	if err == nil || !strings.Contains(err.Error(), "injected plan commit failure") {
		t.Fatal(err)
	}
	p, err := a.TrinoSummaryPlan(ctx, plan.ID)
	if err != nil || p.PlannedCuts != 0 || p.PlannedSources != 0 {
		t.Fatal("rollback advanced cursor", p, err)
	}
	var enrolled int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2`, a.namespace, failed.ID).Scan(&enrolled); err != nil || enrolled != 0 {
		t.Fatal("rollback leaked job", enrolled, err)
	}
	if err = drop(ctx); err != nil {
		t.Fatal(err)
	}
	var concurrent [2]TrinoSummaryBatch
	var failures [2]error
	var wg sync.WaitGroup
	for i := range concurrent {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			concurrent[i], failures[i] = a.PlanTrinoSummaryBatch(ctx, plan.ID, 0, engine)
		}(i)
	}
	wg.Wait()
	if failures[0] != nil || failures[1] != nil || !reflect.DeepEqual(concurrent[0], concurrent[1]) {
		t.Fatal("concurrent enrollment diverged", failures)
	}
	first := concurrent[0]
	if err != nil || first.Through != 128 || len(first.Input.Sources) != 128 {
		t.Fatal(first, err)
	}
	wire, _ := json.Marshal(first)
	if len(wire) > 128<<10 {
		t.Fatal("batch metadata grew beyond bounds", len(wire))
	}
	calls := engine.calls
	a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
	replay, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, 0, engine)
	if err != nil || !reflect.DeepEqual(first, replay) || engine.calls != calls {
		t.Fatal("replay re-read index or changed job", err)
	}
	if _, err = a.PlanTrinoSummaryBatch(ctx, plan.ID, 129, engine); !errors.Is(err, ErrConflict) {
		t.Fatal("cursor skipped", err)
	}
	second, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, 128, engine)
	if err != nil || second.Through != 256 {
		t.Fatal(second, err)
	}
	engine.invalid = true
	if _, err = a.PlanTrinoSummaryBatch(ctx, plan.ID, 256, engine); err == nil {
		t.Fatal("overlapping/extra source coverage sealed")
	}
	p, err = a.TrinoSummaryPlan(ctx, plan.ID)
	if err != nil || p.Planned || p.PlannedCuts != 256 {
		t.Fatal(p, err)
	}
	engine.invalid = false
	last, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, 256, engine)
	if err != nil || last.Through != 257 {
		t.Fatal(last, err)
	}
	p, err = a.TrinoSummaryPlan(ctx, plan.ID)
	if err != nil || !p.Planned || p.PlannedCuts != 257 || p.PlannedSources != 257 {
		t.Fatal(p, err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("planned source holds released", err)
	}
	if _, err = a.CountSummaryProjection(ctx, cut.Coverage.Tenant); err == nil {
		t.Fatal("planning fabricated serving authority")
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2`, a.namespace, plan.ID).Scan(&enrolled); err != nil || enrolled != 3 {
		t.Fatal(enrolled, err)
	}
	t.Logf("control-only physical_cuts=257 batches=3 max_batch_bytes=%d rollback=true restart_replay_without_engine_read=true", len(wire))
}
