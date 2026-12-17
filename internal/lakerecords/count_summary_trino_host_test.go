package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestTrinoSummaryHostClaims(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	for _, request := range []string{"first", "second"} {
		if _, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, request); err != nil {
			t.Fatal(err)
		}
	}
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, Lease: time.Second}}
	var claims [2]trinoHostClaim
	var failures [2]error
	var joined sync.WaitGroup
	for n := range claims {
		joined.Add(1)
		go func(n int) { defer joined.Done(); claims[n], failures[n] = h.claim(ctx) }(n)
	}
	joined.Wait()
	if failures[0] != nil || failures[1] != nil || claims[0].ID == claims[1].ID {
		t.Fatal("claims not disjoint", claims, failures)
	}
	if _, err := h.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("live claim stolen", err)
	}
	if err := h.renew(ctx, claims[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET host_lease_until='-infinity' WHERE namespace=$1 AND id=$2`, a.namespace, claims[0].ID); err != nil {
		t.Fatal(err)
	}
	replacement, err := h.claim(ctx)
	if err != nil || replacement.ID != claims[0].ID || replacement.Fence <= claims[0].Fence {
		t.Fatal(replacement, err)
	}
	if err = h.renew(ctx, claims[0]); !errors.Is(err, ErrConflict) {
		t.Fatal("stale heartbeat accepted", err)
	}
	if err = h.finish(ctx, claims[0], true, 0); !errors.Is(err, ErrConflict) {
		t.Fatal("stale completion accepted", err)
	}
	if err = h.finish(ctx, replacement, false, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err = h.finish(ctx, claims[1], false, 0); err != nil {
		t.Fatal(err)
	}
	next, err := h.claim(ctx)
	if err != nil || next.ID != claims[1].ID {
		t.Fatal("delayed failure starved healthy work", next, err)
	}
	if err = h.finish(ctx, next, true, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = h.claim(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("done/delayed work reclaimed", err)
	}
}

func TestTrinoSummaryHostHeartbeat(t *testing.T) {
	for _, fail := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var renewals atomic.Int32
		renew := func(context.Context) error {
			renewals.Add(1)
			if fail {
				return ErrConflict
			}
			return nil
		}
		err := trinoHostHeartbeat(ctx, time.Second, renew, func(ctx context.Context) error {
			timer := time.NewTimer(800 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		})
		cancel()
		if fail && (!errors.Is(err, ErrConflict) || !errors.Is(err, context.Canceled)) {
			t.Fatal("heartbeat failure did not cancel operation", err)
		}
		if !fail && (err != nil || renewals.Load() < 2) {
			t.Fatal("lease not maintained", renewals.Load(), err)
		}
	}
}

func TestTrinoSummaryHostHeartbeatCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	err := trinoHostHeartbeat(ctx, time.Second, func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}, func(ctx context.Context) error {
		select {
		case <-started:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal("successful turn misreported interrupted heartbeat", err)
	}
}

func TestTrinoSummaryHostJobHeartbeat(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "job-heartbeat")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	scope, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Lease: time.Second}}
	err = h.job(ctx, scope.ID, scope.Binding, func(ctx context.Context, _ *trino.SummaryJournal) error {
		timer := time.NewTimer(1300 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		if _, e := trino.ClaimSummaryJob(ctx, a.control, a.namespace, scope.ID, scope.Binding, time.Second); !errors.Is(e, trino.ErrSummaryFence) {
			return errors.New("renewed job was stolen")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, scope.ID, scope.Binding, time.Second)
	if err != nil {
		t.Fatal("job lease not released", err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoSummaryHostUnknownRemainsProtected(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "host-unknown")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	scope, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, scope.ID, scope.Binding, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = trino.StageSummaryScope(ctx, retirementNoIdentity{}, j, scope.Input, scope.Table, func(context.Context, trino.TableName, string) (trino.Result, error) {
		return trino.Result{}, ErrUnknown
	}); !errors.Is(err, ErrUnknown) {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	client, _ := trino.New("http://127.0.0.1:1") // no request is permitted/needed for an unknown ID
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, Lease: time.Second, TurnTimeout: time.Second, ErrorDelay: time.Minute}, client: client}
	if worked, e := h.RunNext(ctx); !worked || !errors.Is(e, trino.ErrSummaryUnknown) {
		t.Fatal(worked, e)
	}
	var done, delayed bool
	if err = a.control.QueryRowContext(ctx, `SELECT host_done,host_ready_at>clock_timestamp() FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, s.ID).Scan(&done, &delayed); err != nil || done || !delayed {
		t.Fatal(done, delayed, err)
	}
	s, err = a.TrinoSummaryAdmission(ctx, s.ID)
	if err != nil || s.Cleaned != 0 || s.State != "retiring" {
		t.Fatal("unknown work lost protection", s, err)
	}
}

func TestTrinoSummaryHostRetirementFence(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "retirement-fence")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); err != nil {
		t.Fatal(err)
	}
	h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace, Lease: time.Second}}
	old, err := h.claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET host_lease_until='-infinity' WHERE namespace=$1 AND id=$2`, a.namespace, s.ID); err != nil {
		t.Fatal(err)
	}
	current, err := h.claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.beginTrinoSummaryRetirement(ctx, s.ID, &old); !errors.Is(err, ErrConflict) {
		t.Fatal("stale host retired live work", err)
	}
	s, err = a.TrinoSummaryAdmission(ctx, s.ID)
	if err != nil || s.State != "executing" {
		t.Fatal(s, err)
	}
	if _, err = a.beginTrinoSummaryRetirement(ctx, s.ID, &current); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoSummaryHostStopsObsoleteStages(t *testing.T) {
	for _, state := range []string{"capturing", "sealed", "executing", "unknown"} {
		t.Run(state, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t)
			s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "obsolete-stage")
			if err != nil {
				t.Fatal(err)
			}
			if state != "capturing" {
				if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
					t.Fatal(err)
				}
			}
			if state == "executing" || state == "unknown" {
				scope, e := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
				if e != nil {
					t.Fatal(e)
				}
				if state == "unknown" {
					j, e := trino.ClaimSummaryJob(ctx, a.control, a.namespace, scope.ID, scope.Binding, time.Second)
					if e != nil {
						t.Fatal(e)
					}
					_, e = trino.StageSummaryScope(ctx, retirementNoIdentity{}, j, scope.Input, scope.Table,
						func(context.Context, trino.TableName, string) (trino.Result, error) {
							return trino.Result{}, ErrUnknown
						})
					if !errors.Is(e, ErrUnknown) {
						t.Fatal(e)
					}
				}
			}
			// A real source-contract change advances the epoch via its trigger.
			if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='12' WHERE namespace=$1`, a.namespace); err != nil {
				t.Fatal(err)
			}
			// No engine or catalog client exists: the next stage must not run.
			h := &TrinoSummaryHost{c: TrinoSummaryHostConfig{Admission: a, Catalog: "lake", Schema: a.namespace,
				PageSize: 128, Lease: 30 * time.Second, TurnTimeout: 10 * time.Second, ErrorDelay: time.Second}}
			if worked, e := h.RunNext(ctx); !worked || e != nil {
				t.Fatal(worked, e)
			}
			s, err = a.TrinoSummaryAdmission(ctx, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if state == "capturing" || state == "sealed" {
				if s.State != "abandoned" || s.Cleaned != s.Captured {
					t.Fatal("undispatched generation was not abandoned", s)
				}
				var jobs int
				if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1`, a.namespace).Scan(&jobs); err != nil || jobs != 0 {
					t.Fatal("obsolete generation started engine work", jobs, err)
				}
				return
			}
			if s.State != "retiring" || s.Cleaned != 0 || s.Captured != 1 {
				t.Fatal("early retirement released source protection", s)
			}
			if state == "unknown" {
				if _, err = a.AdvanceTrinoSummaryRetirement(ctx, s.ID, nil); !errors.Is(err, trino.ErrSummaryUnknown) {
					t.Fatal("obsolete input treated unknown execution as safe", err)
				}
				s, err = a.TrinoSummaryAdmission(ctx, s.ID)
				if err != nil || s.Cleaned != 0 {
					t.Fatal("unknown operation lost its source hold", s, err)
				}
			} else {
				retired := drainTrinoRetirement(t, ctx, a, s.ID, nil)
				if retired.Admission.State != "retired" || retired.Admission.Cleaned != 1 {
					t.Fatal("undispatched retirement did not complete", retired)
				}
			}
		})
	}
}

func TestTrinoSummaryHostPublicationParity(t *testing.T) {
	t.Run("SingleSource", func(t *testing.T) { testTrinoSummaryPublicationParity(t, false, true) })
	t.Run("MultipleSources", func(t *testing.T) { testTrinoSummaryPublicationParity(t, true, true) })
}

func qualifyTrinoSummaryHostCleanup(t *testing.T, ctx context.Context, a *Admission, id string, table trino.TableName, created bool) {
	t.Helper()
	catalog := os.Getenv("COUNT_TASK_CATALOG_ENDPOINT")
	var warehouses struct {
		Warehouses []struct {
			Name string `json:"name"`
			ID   string `json:"warehouse-id"`
		} `json:"warehouses"`
	}
	if err := json.Unmarshal(countInventoryHTTP(t, catalog, "GET", "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000", nil), &warehouses); err != nil {
		t.Fatal(err)
	}
	warehouse := ""
	for _, w := range warehouses.Warehouses {
		if w.Name == "trino-summary" {
			warehouse = w.ID
		}
	}
	if warehouse == "" {
		t.Fatal("missing fixture warehouse")
	}
	tablesURL := catalog + "/catalog/v1/" + warehouse + "/namespaces/" + a.namespace + "/tables"
	c := TrinoSummaryHostConfig{Admission: a, Endpoint: os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), Catalog: "lake", Schema: a.namespace, ControlCatalog: "control", TablesURL: tablesURL, HTTP: &http.Client{Timeout: 10 * time.Second}, PageSize: 1, Workers: 1, Lease: 5 * time.Second, TurnTimeout: time.Minute, IdleDelay: 10 * time.Millisecond, ErrorDelay: time.Second, OnError: func(e error) { t.Error(e) }}
	turns := 0
	for ; turns < 12; turns++ {
		h, err := NewTrinoSummaryHost(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		worked, err := h.RunNext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
	}
	var done bool
	if err := a.control.QueryRowContext(ctx, `SELECT host_done FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, id).Scan(&done); err != nil || !done {
		t.Fatal("cleanup host not complete", done, err)
	}
	progress, err := a.trinoSummaryOutputCleanup(ctx, id)
	if err != nil || progress.Phase != 4 || progress.Checked != 1 {
		t.Fatal(progress, err)
	}
	state, err := a.TrinoSummaryAdmission(ctx, id)
	if err != nil || state.State != "retired" || state.Cleaned != 1 {
		t.Fatal("host did not quiesce/release source", state, err)
	}
	load, err := RESTSnapshotLoader(c.HTTP, tablesURL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = load(ctx, table.Table); err == nil {
		t.Fatal("private table survived autonomous cleanup")
	}
	t.Logf("autonomous_cleanup=true targets=1 created=%v discovered_turns=%d restart_each_turn=true fixture=%s", created, turns, a.namespace)
}

// Only enroll the tenant request. Two fresh hosts discover all subsequent
// source pages/jobs/assembly/publication/release work through the durable queue.
// Recreating the first host after two discovered turns also exercises replay
// with no in-memory generation/source list retained across restart.
func buildTrinoHostFixture(t *testing.T, ctx context.Context, a *Admission, tenant, request, tablesURL string, pageSize ...int) (TrinoSummaryPlan, TrinoSummaryAssembly, PublishedCountSummaryProjection) {
	return buildTrinoHostFixtureMode(t, ctx, a, tenant, request, tablesURL, false, false, pageSize...)
}

func buildTrinoHostFixtureMode(t *testing.T, ctx context.Context, a *Admission, tenant, request, tablesURL string, automatic, history bool, pageSize ...int) (TrinoSummaryPlan, TrinoSummaryAssembly, PublishedCountSummaryProjection) {
	t.Helper()
	var s TrinoSummaryAdmission
	var err error
	if !automatic {
		s, err = a.BeginTrinoSummaryAdmission(ctx, tenant, "lake", a.namespace, request)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		seedTrinoQueue(t, ctx, a, tenant)
	}
	var mu sync.Mutex
	var failures []error
	c := TrinoSummaryHostConfig{Admission: a, Endpoint: os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), Catalog: "lake", Schema: a.namespace, ControlCatalog: "control", TablesURL: tablesURL, HTTP: &http.Client{Timeout: 10 * time.Second}, PageSize: 1, Workers: 1, Lease: 5 * time.Second, TurnTimeout: time.Minute, IdleDelay: 10 * time.Millisecond, ErrorDelay: 50 * time.Millisecond, OnError: func(e error) { mu.Lock(); failures = append(failures, e); mu.Unlock() }}
	c.AutomaticEnrollment = automatic
	var historyProbe *trinoHistoryProbe
	if history {
		historyProbe = &trinoHistoryProbe{previous: map[string]int{}}
		c.HTTP.Transport = historyProbe
	}
	if len(pageSize) > 0 {
		c.PageSize = pageSize[0]
	}
	first, err := NewTrinoSummaryHost(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if automatic {
		if worked, e := first.RunEnrollmentNext(ctx); e != nil || !worked {
			t.Fatal(worked, e)
		}
		if err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND state IN ('capturing','sealed')`, a.namespace).Scan(&s.ID); err != nil {
			t.Fatal(err)
		}
	}
	for n := 0; n < 2; n++ {
		if worked, e := first.RunNext(ctx); e != nil || !worked {
			t.Fatal("initial discovered turn", worked, e)
		}
	}
	hosts := make([]*TrinoSummaryHost, 2)
	for n := range hosts {
		hosts[n], err = NewTrinoSummaryHost(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
	}
	run, cancel := context.WithCancel(ctx)
	joined := make(chan error, 2)
	for _, h := range hosts {
		go func(h *TrinoSummaryHost) { joined <- h.Run(run) }(h)
	}
	defer func() {
		cancel()
		for range hosts {
			if e := <-joined; !errors.Is(e, context.Canceled) {
				t.Error("host shutdown", e)
			}
		}
	}()
	deadline := time.NewTimer(100 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var done bool
		if err = a.control.QueryRowContext(ctx, `SELECT host_done FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, s.ID).Scan(&done); err != nil {
			t.Fatal(err)
		}
		if done {
			if !automatic {
				break
			}
			var drained bool
			if err = a.control.QueryRowContext(ctx, `SELECT requested=completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&drained); err != nil {
				t.Fatal(err)
			}
			if drained {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-deadline.C:
			mu.Lock()
			t.Errorf("host did not complete: %v", failures)
			mu.Unlock()
			t.FailNow()
		case <-tick.C:
		}
	}
	mu.Lock()
	observed := append([]error(nil), failures...)
	mu.Unlock()
	if history {
		if len(observed) != 1 || !errors.Is(observed[0], errTrinoHistoryReply) {
			t.Fatal("native history fault/recovery mismatch", observed)
		}
		historyProbe.verify(t)
	} else if len(observed) != 0 {
		t.Fatal("host reported failures", observed)
	}
	published, err := a.CountSummaryProjection(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.TrinoSummaryPlan(ctx, published.Projection.SourceSet.ID)
	if err != nil || p.Admission != s.ID {
		t.Fatal(p, err)
	}
	b, err := a.TrinoSummaryAssembly(ctx, p.ID)
	if err != nil || !b.Complete {
		t.Fatal(b, err)
	}
	s, err = a.TrinoSummaryAdmission(ctx, s.ID)
	if err != nil || s.State != "published" || s.Captured != s.Cleaned {
		t.Fatal("host left unpublished/held work", s, err)
	}
	cleanup, err := a.trinoSummaryOutputCleanup(ctx, s.ID)
	var batches int64
	if err != nil || cleanup.Phase != 4 {
		t.Fatal("host left published scratch", cleanup, err)
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2`, a.namespace, p.ID).Scan(&batches); err != nil || cleanup.Checked != 2+3*batches {
		t.Fatal("incorrect published scratch scope", cleanup, batches, err)
	}
	var scratchDone bool
	if err = a.control.QueryRowContext(ctx, `SELECT scratch_done FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, s.ID).Scan(&scratchDone); err != nil || !scratchDone {
		t.Fatal("host did not acknowledge scratch cleanup", scratchDone, err)
	}
	var unqualified int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_operations o JOIN lake_admission.trino_summary_jobs j ON j.namespace=o.namespace AND j.id=o.job WHERE o.namespace=$1 AND NOT o.queued_registration AND (j.id IN (SELECT job FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1 AND admission=$2) OR j.id=$3 OR j.id IN (SELECT job FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$3) OR j.id IN (SELECT job FROM lake_admission.trino_summary_assembly_steps WHERE namespace=$1 AND plan=$3))`, a.namespace, s.ID, p.ID).Scan(&unqualified); err != nil || unqualified != 0 {
		t.Fatal("host used unqualified submission", unqualified, err)
	}
	t.Logf("autonomous_hosts=2 sources=%d captured_and_released=%d restart_after_two_turns=true all_submissions_qualified=true fixture=%s", s.Expected, s.Cleaned, a.namespace)
	return p, b, published
}
