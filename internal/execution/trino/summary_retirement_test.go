package trino

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTerminalQueryRequiresFinalEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, state, retry string
		final              bool
		status             int
		want               bool
	}{
		{"finished", "FINISHED", "NONE", true, 200, true},
		{"failed", "FAILED", "NONE", true, 200, true},
		{"not_final", "FAILED", "NONE", false, 200, false},
		{"running", "RUNNING", "NONE", true, 200, false},
		{"retry", "FAILED", "TASK", true, 200, false},
		{"missing_policy", "FINISHED", "", true, 200, false},
		{"missing", "FAILED", "NONE", true, 404, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/v1/query/q1" {
					t.Error("unexpected request", r.Method, r.URL)
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"queryId":"q1","state":%q,"finalQueryInfo":%t,"retryPolicy":%q}`, tc.state, tc.final, tc.retry)
			}))
			defer s.Close()
			c, _ := New(s.URL)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			proof, err := c.Terminal(ctx, "q1")
			if (err == nil) != tc.want || err == nil && !proof.Valid("q1") {
				t.Fatal(proof, err)
			}
		})
	}
}

func TestRetireTerminalCancellationNeverProvesQuiescence(t *testing.T) {
	for _, tc := range []struct {
		name, state, retry    string
		final                 bool
		status, cancelStatus  int
		wantCancel, wantProof bool
	}{
		{"running", "RUNNING", "NONE", false, 200, 204, true, false},
		{"finishing", "FINISHING", "NONE", false, 200, 204, true, false},
		{"lost_reply", "RUNNING", "NONE", false, 200, 503, true, false},
		{"denied", "RUNNING", "NONE", false, 200, 403, true, false},
		{"finished", "FINISHED", "NONE", true, 200, 204, false, true},
		{"failed", "FAILED", "NONE", true, 200, 204, false, true},
		{"tasks_draining", "FAILED", "NONE", false, 200, 204, false, false},
		{"missing", "RUNNING", "NONE", false, 410, 204, false, false},
		{"wrong_policy", "RUNNING", "TASK", false, 200, 204, false, false},
		{"missing_policy", "RUNNING", "", false, 200, 204, false, false},
		{"unknown_state", "SURPRISE", "NONE", false, 200, 204, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cancels := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/query/q1" {
					t.Error("unexpected query", r.URL)
					return
				}
				if r.Method == "DELETE" {
					cancels++
					w.WriteHeader(tc.cancelStatus)
					return
				}
				if r.Method != "GET" {
					t.Error("unexpected method", r.Method)
					return
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"queryId":"q1","state":%q,"finalQueryInfo":%t,"retryPolicy":%q}`, tc.state, tc.final, tc.retry)
			}))
			defer s.Close()
			c, _ := New(s.URL)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			proof, err := c.RetireTerminal(ctx, "q1")
			if (err == nil) != tc.wantProof || (cancels == 1) != tc.wantCancel || (!tc.wantProof && proof.Valid("q1")) {
				t.Fatal(proof, err, cancels)
			}
		})
	}
}

func TestRetireTerminalFencedCancellationNeedsLaterFinalLookup(t *testing.T) {
	ctx, db, id, in, _, _, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.begin(ctx, 0, "private write"); err != nil {
		t.Fatal(err)
	}
	if err = j.observe(ctx, 0, "q1"); err != nil {
		t.Fatal(err)
	}
	final := false
	cancels := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			cancels++
			var state string
			if err := db.QueryRowContext(ctx, "SELECT retirement FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2", in.Namespace, id).Scan(&state); err != nil || state != "retiring" {
				t.Error("cancel before permanent fence", state, err)
			}
			w.WriteHeader(204)
			return
		}
		state := "RUNNING"
		if final {
			state = "FAILED"
		}
		fmt.Fprintf(w, `{"queryId":"q1","state":%q,"finalQueryInfo":%t,"retryPolicy":"NONE"}`, state, final)
	}))
	defer s.Close()
	c, _ := New(s.URL)
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, c.RetireTerminal); !errors.Is(err, ErrSummaryUnknown) || cancels != 1 {
		t.Fatal("acknowledgment authorized retirement", err, cancels)
	}
	var proof bool
	if err = db.QueryRowContext(ctx, "SELECT terminal IS NOT NULL FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2", in.Namespace, id).Scan(&proof); err != nil || proof {
		t.Fatal("cancellation acknowledgment persisted as terminal proof", proof, err)
	}
	final = true
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, c.RetireTerminal); err != nil || cancels != 1 {
		t.Fatal(err, cancels)
	}
}

func TestSummaryRetirementFencesAndPersistsTerminalProof(t *testing.T) {
	ctx, db, id, in, _, _, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.begin(ctx, 0, "private write"); err != nil {
		t.Fatal(err)
	}
	if err = j.observe(ctx, 0, "q1"); err != nil {
		t.Fatal(err)
	}
	lookup := func(context.Context, string) (TerminalQuery, error) {
		return TerminalQuery{QueryID: "q1", State: "FAILED", Final: false, RetryPolicy: "NONE"}, nil
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, lookup); !errors.Is(err, ErrSummaryUnknown) {
		t.Fatal(err)
	}
	if _, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("retiring job reclaimed", err)
	}
	if err = j.observe(ctx, 0, "q2"); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("late observer accepted", err)
	}
	if err = j.complete(ctx, 0, Result{}); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("late completion accepted", err)
	}
	if err = j.Renew(ctx, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("retired renewal", err)
	}
	// Fail the final state COMMIT after the per-query proof has persisted.
	fault := "retire_" + in.Namespace
	if _, err = db.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'retirement commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+in.Namespace+"' AND NEW.retirement='quiescent') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	drop := func(ctx context.Context) error {
		_, e := db.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_jobs; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = drop(ctx)
	})
	lookup = func(context.Context, string) (TerminalQuery, error) {
		return TerminalQuery{QueryID: "q1", State: "FAILED", Final: true, RetryPolicy: "NONE"}, nil
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, lookup); err == nil {
		t.Fatal("missing COMMIT failure")
	}
	if err = drop(ctx); err != nil {
		t.Fatal(err)
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); err != nil {
		t.Fatal("persisted proof not replayable", err)
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); err != nil {
		t.Fatal(err)
	}
}

func TestSummaryRetirementUnknownIdentityAndLegacyRemainBlocked(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		ctx, db, id, in, _, _, binding := journalFixture(t)
		j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = j.begin(ctx, 0, "private write"); err != nil {
			t.Fatal(err)
		}
		if legacy {
			if err = j.observe(ctx, 0, "q1"); err != nil {
				t.Fatal(err)
			}
			if _, err = db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET retirement_safe=false WHERE namespace=$1 AND id=$2`, in.Namespace, id); err != nil {
				t.Fatal(err)
			}
		}
		lookup := func(context.Context, string) (TerminalQuery, error) {
			t.Fatal("unsafe identity looked up")
			return TerminalQuery{}, nil
		}
		if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, lookup); !errors.Is(err, ErrSummaryUnknown) {
			t.Fatal(legacy, err)
		}
	}
}

func TestSummaryRetirementNoSubmission(t *testing.T) {
	ctx, db, id, in, _, _, binding := journalFixture(t)
	if err := QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal(err)
	}
}

func TestSummaryUnknownReadNeverReusesQueryIdentity(t *testing.T) {
	ctx, db, id, in, stage, proof, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	statements, _ := summaryStatements(in, stage)
	if _, err = j.begin(ctx, 0, statements[0]); err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	if err = j.complete(ctx, 0, Result{UpdateCount: &zero}); err != nil {
		t.Fatal(err)
	}
	if _, err = j.begin(ctx, 1, statements[1]); err != nil {
		t.Fatal(err)
	}
	if err = j.observe(ctx, 1, "original_reader"); err != nil {
		t.Fatal(err)
	}
	backend := &journalBackend{created: map[string]string{}}
	client, err := NewJournaledSummaryClient(backend, j, in, stage, proof, backend.recover)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = StageCountSummary(ctx, client, in, stage, func(string) error { return nil }); !errors.Is(err, ErrSummaryUnknown) || backend.calls != 0 {
		t.Fatal("unknown SELECT resubmitted under old identity", backend.calls, err)
	}
}
