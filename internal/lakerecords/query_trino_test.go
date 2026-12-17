package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"jsonstorage/internal/execution/trino"
)

func trinoReadFixture(t *testing.T) (context.Context, *QueryReader, QueryCut) {
	t.Helper()
	dsn := os.Getenv("TRINO_SUMMARY_TEST_CONTROL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS lake_admission;`+queryProtectionDDL+trinoQueryDDL); err != nil {
		t.Fatal(err)
	}
	ns := fmt.Sprintf("trino_read_%d", time.Now().UnixNano())
	a := &Admission{control: db, namespace: ns, store: &Store{prefix: "lake.fixture"}}
	snap := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://fixture/data/v1.metadata.json"}
	r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return snap, nil }, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	cut := QueryCut{reader: r, tenant: "tenant", tables: map[string]TableSnapshot{"docs": snap}, until: time.Now().Add(time.Minute)}
	if err = r.registerCut(ctx, &cut, nil); err != nil {
		t.Fatal(err)
	}
	if err = r.finalizeCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	return ctx, r, cut
}

func trinoReadUses(t *testing.T, r *QueryReader) int {
	t.Helper()
	var n int
	if err := r.admission.control.QueryRow(`SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1`, r.admission.namespace).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTrinoQueryClosedCleanup(t *testing.T) {
	ctx, r, cut := trinoReadFixture(t)
	remote := &TrinoQueryReader{reader: r, origin: "http://qualified"}
	var closed []string
	for i := 0; i < 3; i++ {
		u, err := r.beginTrinoQuery(ctx, cut, remote.origin, strings.Repeat("a", 64))
		if err != nil {
			t.Fatal(err)
		}
		if err = u.begin(ctx, "SELECT pinned"); err != nil {
			t.Fatal(err)
		}
		if err = r.admission.retireTrinoQuery(ctx, remote.origin, u.id, nil); err != nil {
			t.Fatal(err)
		}
		closed = append(closed, u.id)
	}
	count := func() int {
		var n int
		if err := r.admission.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_query_executions WHERE namespace=$1`, r.admission.namespace).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if err := remote.pruneClosed(ctx, 2); err != nil || count() != 3 {
		t.Fatal("grace period", err)
	}
	if _, err := r.admission.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET closed_at=clock_timestamp()-interval '2 hours' WHERE namespace=$1`, r.admission.namespace); err != nil {
		t.Fatal(err)
	}
	unknown, err := r.beginTrinoQuery(ctx, cut, remote.origin, strings.Repeat("b", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err = unknown.begin(ctx, "SELECT unknown"); err != nil {
		t.Fatal(err)
	}
	if err = unknown.observe(ctx, trino.QueryRegistration{ID: "unknown"}); err != nil {
		t.Fatal(err)
	}
	// Even stale deadlines and a synthetic old timestamp cannot make an
	// unresolved remote use eligible for metadata cleanup.
	if _, err = r.admission.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET deadline=clock_timestamp()-interval '3 hours',closed_at=clock_timestamp()-interval '2 hours' WHERE namespace=$1 AND id=$2`, r.admission.namespace, unknown.id); err != nil {
		t.Fatal(err)
	}
	if err = remote.pruneClosed(ctx, 2); err != nil || count() != 2 || trinoReadUses(t, r) != 1 {
		t.Fatal("bounded cleanup", err)
	}
	if err = remote.pruneClosed(ctx, 2); err != nil || count() != 1 || trinoReadUses(t, r) != 1 {
		t.Fatal("unknown removed", err)
	}
	var ops int
	if err = r.admission.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_query_operations WHERE namespace=$1`, r.admission.namespace).Scan(&ops); err != nil || ops != 1 {
		t.Fatal("operation cleanup", ops, err)
	}
	if err = unknown.observe(ctx, trino.QueryRegistration{ID: "late"}); !errors.Is(err, ErrQueryCut) {
		t.Fatal("expired observer", err)
	}
	// Closed IDs are never reusable after pruning; delayed observers fail.
	u := &trinoQueryUse{a: r.admission, id: closed[0], pin: cut.pin, origin: remote.origin, binding: strings.Repeat("a", 64)}
	if err = u.begin(ctx, "late"); err == nil {
		t.Fatal("pruned execution revived")
	}
}

func TestTrinoQueryJournalRecovery(t *testing.T) {
	for _, tc := range []struct {
		name        string
		observed    bool
		proof       trino.TerminalQuery
		wantRelease bool
	}{
		{"undispatched", false, trino.TerminalQuery{}, true},
		{"missing_history", true, trino.TerminalQuery{}, false},
		{"running", true, trino.TerminalQuery{QueryID: "q1", State: "RUNNING", RetryPolicy: "NONE"}, false},
		{"finished_not_final", true, trino.TerminalQuery{QueryID: "q1", State: "FINISHED", RetryPolicy: "NONE"}, false},
		{"wrong_id", true, trino.TerminalQuery{QueryID: "other", State: "FINISHED", Final: true, RetryPolicy: "NONE"}, false},
		{"retries_enabled", true, trino.TerminalQuery{QueryID: "q1", State: "FINISHED", Final: true, RetryPolicy: "QUERY"}, false},
		{"finished", true, trino.TerminalQuery{QueryID: "q1", State: "FINISHED", Final: true, RetryPolicy: "NONE"}, true},
		{"failed_final", true, trino.TerminalQuery{QueryID: "q1", State: "FAILED", Final: true, RetryPolicy: "NONE"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, r, cut := trinoReadFixture(t)
			u, err := r.beginTrinoQuery(ctx, cut, "http://qualified", strings.Repeat("a", 64))
			if err != nil {
				t.Fatal(err)
			}
			if err = u.begin(ctx, "SELECT pinned"); err != nil {
				t.Fatal(err)
			}
			if tc.observed {
				if err = u.observe(ctx, trino.QueryRegistration{ID: "q1"}); err != nil {
					t.Fatal(err)
				}
			}
			// Local reader close, cursor expiration and process-owner cleanup are
			// deliberately insufficient to retire a remote execution.
			if err = r.ReleaseCut(ctx, cut); err != nil {
				t.Fatal(err)
			}
			if err = r.Close(); err != nil {
				t.Fatal(err)
			}
			if n := trinoReadUses(t, r); n != 1 {
				t.Fatal("local close released remote hold", n)
			}
			lookup := func(context.Context, trino.QueryRegistration) (trino.TerminalQuery, error) { return tc.proof, nil }
			err = r.admission.retireTrinoQuery(ctx, "http://qualified", u.id, lookup)
			if (err == nil) != tc.wantRelease {
				t.Fatal(err)
			}
			if n := trinoReadUses(t, r); (n == 0) != tc.wantRelease {
				t.Fatal("wrong hold count", n)
			}
			if err = u.observe(ctx, trino.QueryRegistration{ID: "q1"}); err == nil {
				t.Fatal("late observer accepted")
			}
			u.ordinal++
			if err = u.begin(ctx, "SELECT delayed"); err == nil {
				t.Fatal("late submission accepted")
			}
			// A replacement controller can finish cleanup, without the old reader.
			a := &Admission{control: r.admission.control, namespace: r.admission.namespace}
			final := func(_ context.Context, registration trino.QueryRegistration) (trino.TerminalQuery, error) {
				return trino.TerminalQuery{QueryID: registration.ID, State: "FAILED", Final: true, RetryPolicy: "NONE"}, nil
			}
			if err = a.retireTrinoQuery(ctx, "http://qualified", u.id, final); err != nil {
				t.Fatal(err)
			}
			if err = a.retireTrinoQuery(ctx, "http://qualified", u.id, nil); err != nil {
				t.Fatal("idempotent cleanup", err)
			}
			if n := trinoReadUses(t, r); n != 0 {
				t.Fatal(n)
			}
		})
	}
}

func TestTrinoQueryJournalIsolation(t *testing.T) {
	ctx, r, cut := trinoReadFixture(t)
	u, err := r.beginTrinoQuery(ctx, cut, "http://qualified", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err = u.begin(ctx, "SELECT pinned"); err != nil {
		t.Fatal(err)
	}
	if err = u.begin(ctx, "SELECT pinned"); err == nil {
		t.Fatal("submission replayed")
	}
	if err = r.admission.retireTrinoQuery(ctx, "http://wrong", u.id, nil); err == nil {
		t.Fatal("foreign origin accepted")
	}
	if n := trinoReadUses(t, r); n != 1 {
		t.Fatal(n)
	}
	bad := cut
	bad.tables = map[string]TableSnapshot{"docs": cut.tables["docs"]}
	s := bad.tables["docs"]
	s.SnapshotID++
	bad.tables["docs"] = s
	if _, err = r.beginTrinoQuery(ctx, bad, "http://qualified", strings.Repeat("a", 64)); err == nil {
		t.Fatal("forged snapshot accepted")
	}
	if n := trinoReadUses(t, r); n != 1 {
		t.Fatal("failed admission leaked", n)
	}
	if err = r.admission.retireTrinoQuery(ctx, "http://qualified", u.id, nil); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoQueryAutomaticRecovery(t *testing.T) {
	ctx, r, cut := trinoReadFixture(t)
	var final atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.URL.Path == "/v1/info":
			fmt.Fprint(w, `{"nodeVersion":{"version":"483"},"coordinator":true}`)
		case req.Method == "DELETE":
			w.WriteHeader(204) // acknowledgment is not evidence
		case strings.HasPrefix(req.URL.Path, "/v1/query/"):
			id := strings.TrimPrefix(req.URL.Path, "/v1/query/")
			state := "RUNNING"
			if final.Load() {
				state = "FAILED"
			}
			fmt.Fprintf(w, `{"queryId":%q,"state":%q,"finalQueryInfo":%t,"retryPolicy":"NONE"}`, id, state, final.Load())
		default:
			t.Error("unexpected request", req.Method, req.URL)
			w.WriteHeader(500)
		}
	}))
	defer s.Close()
	c, err := trino.NewQueuedClient(ctx, s.URL)
	if err != nil {
		t.Fatal(err)
	}
	u, err := r.beginTrinoQuery(ctx, cut, s.URL, strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if err = u.begin(ctx, "SELECT pinned"); err != nil {
		t.Fatal(err)
	}
	if err = u.observe(ctx, trino.QueryRegistration{ID: "q1"}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.admission.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET deadline=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND id=$2`, r.admission.namespace, u.id); err != nil {
		t.Fatal(err)
	}
	replacement, err := NewTrinoQueryReader(r, c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = replacement.Recover(ctx, 16); err == nil {
		t.Fatal("cancellation acknowledgment released holds")
	}
	if n := trinoReadUses(t, r); n != 1 {
		t.Fatal(n)
	}
	final.Store(true)
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	observed := make(chan int, 1)
	go func() {
		done <- replacement.RunRecovery(work, 20*time.Millisecond, func(n int, e error) {
			if n > 0 {
				select {
				case observed <- n:
				default:
				}
			}
		})
	}()
	select {
	case <-observed:
	case <-time.After(4 * time.Second):
		t.Fatal("automatic recovery did not release final query")
	}
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if n := trinoReadUses(t, r); n != 0 {
		t.Fatal(n)
	}
}

func TestTrinoQueryRejectsUnqualifiedClient(t *testing.T) {
	c, err := trino.New("http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewTrinoQueryReader(&QueryReader{protectCuts: true}, c); err == nil {
		t.Fatal("unqualified client accepted")
	}
	if _, err = NewTrinoQueryReader(nil, nil); err == nil {
		t.Fatal("nil client accepted")
	}
	if !errors.Is(trinoOutputError(trino.ErrQueryOutputBudget), ErrQueryBudget) {
		t.Fatal("output budget mapping")
	}
	if !errors.Is(trinoOutputError(trino.ErrQueryOutputInvalid), ErrEvidence) {
		t.Fatal("integrity mapping")
	}
}
