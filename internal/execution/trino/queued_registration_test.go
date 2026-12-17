package trino

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueuedRegistrationQualification(t *testing.T) {
	for _, version := range []string{"483", "482", "484", ""} {
		t.Run(version, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/info" || r.Method != "GET" {
					t.Error("unexpected request", r.URL)
				}
				fmt.Fprintf(w, `{"nodeVersion":{"version":%q},"coordinator":true,"starting":false}`, version)
			}))
			defer s.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := NewQueuedClient(ctx, s.URL)
			if (err == nil) != (version == "483") {
				t.Fatal(err)
			}
		})
	}
}

func TestQueuedRegistrationRequiresObserverBeforeDispatch(t *testing.T) {
	var posts, gets atomic.Int32
	var endpoint string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/info":
			fmt.Fprint(w, `{"nodeVersion":{"version":"483"},"coordinator":true}`)
		case r.Method == "POST":
			posts.Add(1)
			fmt.Fprintf(w, `{"id":"q1","stats":{"state":"QUEUED"},"nextUri":%q}`, endpoint+"/v1/statement/queued/q1/secret/1")
		case r.Method == "GET":
			gets.Add(1)
			fmt.Fprint(w, `{"id":"q1","stats":{"state":"FINISHED"}}`)
		case r.Method == "DELETE":
			w.WriteHeader(204)
		default:
			t.Error(r.Method)
		}
	}))
	defer s.Close()
	endpoint = s.URL
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewQueuedClient(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Query(ctx, "SELECT 1"); err == nil || posts.Load() != 0 {
		t.Fatal("missing observer submitted", err)
	}
	if _, err = c.QueryObserved(ctx, "SELECT 1", func(string) error { return ErrSummaryFence }); !errors.Is(err, ErrSummaryFence) || gets.Load() != 0 {
		t.Fatal("fenced observer dispatched", err, gets.Load())
	}
	if _, err = c.QueryObserved(ctx, "SELECT 1", func(string) error { return nil }); err != nil || gets.Load() != 1 {
		t.Fatal("durable observer did not dispatch", err, gets.Load())
	}
}

func TestQueuedRegistrationDoesNotUpgradeExistingIntent(t *testing.T) {
	ctx, db, id, in, _, _, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.begin(ctx, 0, "statement"); err != nil {
		t.Fatal(err)
	}
	if _, err = j.beginForClient(ctx, 0, "statement", &Client{queuedRegistration: true}); err != nil {
		t.Fatal(err)
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); !errors.Is(err, ErrSummaryUnknown) {
		t.Fatal("legacy unknown intent upgraded", err)
	}
}

func TestQueuedRegistrationObservedIdentityStillNeedsTerminal(t *testing.T) {
	ctx, db, id, in, _, _, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = j.beginForClient(ctx, 0, "statement", &Client{queuedRegistration: true}); err != nil {
		t.Fatal(err)
	}
	if err = j.observe(ctx, 0, "q1"); err != nil {
		t.Fatal(err)
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); !errors.Is(err, ErrSummaryUnknown) {
		t.Fatal("possibly dispatched query released", err)
	}
}

func TestQueuedRegistrationObserverCommitFailure(t *testing.T) {
	ctx, db, id, in, stage, proof, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fault := "queued_" + in.Namespace
	if _, err = db.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'observer commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_operations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+in.Namespace+"' AND NEW.query_id<>'') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_operations; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
	})
	var gets atomic.Int32
	var endpoint string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/info":
			fmt.Fprint(w, `{"nodeVersion":{"version":"483"},"coordinator":true}`)
		case r.Method == "POST":
			fmt.Fprintf(w, `{"id":"q1","stats":{"state":"QUEUED"},"nextUri":%q}`, endpoint+"/v1/statement/queued/q1/secret/1")
		case r.Method == "GET":
			gets.Add(1)
			w.WriteHeader(500)
		case r.Method == "DELETE":
			w.WriteHeader(204)
		}
	}))
	defer s.Close()
	endpoint = s.URL
	c, err := NewQueuedClient(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	jc, err := NewJournaledSummaryClient(c, j, in, stage, proof, func(context.Context, TableName, string) (Result, error) { return Result{}, ErrSummaryUnknown })
	if err != nil {
		t.Fatal(err)
	}
	statements, _ := summaryStatements(in, stage)
	if _, err = jc.QueryObserved(ctx, statements[0], nil); err == nil || gets.Load() != 0 {
		t.Fatal("failed observer dispatched", err, gets.Load())
	}
	var queryID string
	if err = db.QueryRowContext(ctx, `SELECT query_id FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2`, in.Namespace, id).Scan(&queryID); err != nil || queryID != "" {
		t.Fatal(queryID, err)
	}
	if err = QuiesceSummaryJob(ctx, db, in.Namespace, id, nil); err != nil {
		t.Fatal("rolled-back observer prevented safe retirement", err)
	}
}
