package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Test-only latency at the native connector's source read, not a fake query state
// or delayed successful reply. No production statement, receipt or source row is
// changed. The advisory lock blocks this namespace only; control reads/writes
// remain available. Tests using the shared export view must run serially.
type trinoRunningGate struct {
	db        *sql.DB
	tx        *sql.Tx
	namespace string
}

func newTrinoRunningGate(t *testing.T, ctx context.Context, a *Admission) *trinoRunningGate {
	t.Helper()
	var definition string
	if err := a.control.QueryRowContext(ctx, `SELECT pg_get_viewdef('lake_admission.trino_summary_scope_export'::regclass,true)`).Scan(&definition); err != nil {
		t.Fatal(err)
	}
	if !identifier.MatchString(a.namespace) {
		t.Fatal("invalid fixture namespace")
	}
	function := "lake_admission." + a.namespace + "_gate"
	g := &trinoRunningGate{db: a.control, namespace: a.namespace}
	// Restore the exact view and remove only this fixture's function, even on a
	// failed assertion. Unlock first so a connector cannot block DDL cleanup.
	t.Cleanup(func() {
		if g.tx != nil {
			_ = g.tx.Rollback()
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := a.control.ExecContext(cleanup, "CREATE OR REPLACE VIEW lake_admission.trino_summary_scope_export AS "+definition); err != nil {
			t.Error("restore source view", err)
			return
		}
		if _, err := a.control.ExecContext(cleanup, "DROP FUNCTION IF EXISTS "+function+"(text)"); err != nil {
			t.Error(err)
		}
	})
	_, err := a.control.ExecContext(ctx, "CREATE FUNCTION "+function+`(scope text) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$ BEGIN
 IF scope='`+a.namespace+`' THEN PERFORM pg_advisory_xact_lock(7491,hashtext(scope)); END IF;
 RETURN true; END $$`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.control.ExecContext(ctx, "CREATE OR REPLACE VIEW lake_admission.trino_summary_scope_export AS SELECT * FROM ("+strings.TrimSuffix(strings.TrimSpace(definition), ";")+") source WHERE "+function+"(source.namespace)")
	if err != nil {
		t.Fatal(err)
	}
	g.tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = g.tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(7491,hashtext($1))`, a.namespace); err != nil {
		t.Fatal(err)
	}
	return g
}

func (g *trinoRunningGate) release(t *testing.T) {
	t.Helper()
	if g.tx != nil {
		if err := g.tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		g.tx = nil
	}
}

func trinoRunningState(ctx context.Context, endpoint, id string) (string, bool, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint+"/v1/query/"+id+"?pruned=true", nil)
	if err != nil {
		return "", false, err
	}
	req.Header.Set("X-Trino-User", "qualification")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	var info struct {
		QueryID, State string
		FinalQueryInfo bool
	}
	if resp.StatusCode == http.StatusGone {
		// A queued registration has an ID before dispatch creates full QueryInfo.
		return "UNAVAILABLE", false, nil
	}
	if resp.StatusCode != 200 {
		return "", false, fmt.Errorf("query status %d", resp.StatusCode)
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&info); err != nil || info.QueryID != id {
		return "", false, fmt.Errorf("query identity/status: %s %v", info.QueryID, err)
	}
	return info.State, info.FinalQueryInfo, nil
}

func (g *trinoRunningGate) waitRunning(t *testing.T, ctx context.Context, endpoint string, selected *atomic.Value) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	var state string
	for {
		if id, ok := selected.Load().(string); ok {
			var final bool
			var err error
			state, final, err = trinoRunningState(ctx, endpoint, id)
			if err != nil {
				t.Fatal(err)
			}
			var blocked bool
			if err = g.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=7491 AND objid=hashtext($1)::oid AND NOT granted)`, g.namespace).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if state == "RUNNING" && !final && blocked {
				return
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("native query did not reach blocked RUNNING state", state, ctx.Err())
		}
	}
}

func (g *trinoRunningGate) verifyProtectedTakeover(t *testing.T, ctx context.Context, a *Admission, admission, endpoint, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		// Require the replacement to have actually fenced the old journal and
		// attempted retirement, not merely to have started its OS process.
		var fenced bool
		if err := g.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_operations o JOIN lake_admission.trino_summary_jobs j ON j.namespace=o.namespace AND j.id=o.job WHERE o.namespace=$1 AND o.query_id=$2 AND j.retirement='retiring')`, a.namespace, id).Scan(&fenced); err != nil {
			t.Fatal(err)
		}
		if fenced {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("replacement did not attempt active-query retirement", ctx.Err())
		}
	}
	state, final, err := trinoRunningState(ctx, endpoint, id)
	if err != nil || state != "RUNNING" || final {
		t.Fatal("query no longer running at takeover", state, final, err)
	}
	client, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Terminal(ctx, id); err != trino.ErrSummaryUnknown {
		t.Fatal("running query accepted as terminal", err)
	}
	var holds, cleaned, completed int
	if err = g.db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, admission).Scan(&holds); err != nil {
		t.Fatal(err)
	}
	if err = g.db.QueryRowContext(ctx, `SELECT cleaned FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2 AND state='retiring'`, a.namespace, admission).Scan(&cleaned); err != nil {
		t.Fatal(err)
	}
	if err = g.db.QueryRowContext(ctx, `SELECT completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1`, a.namespace).Scan(&completed); err != nil {
		t.Fatal(err)
	}
	if holds != 4 || cleaned != 0 || completed != 0 {
		t.Fatal("active query lost protection", holds, cleaned, completed)
	}
	t.Logf("replacement fenced RUNNING query=%s; source_holds=%d cleaned=%d acknowledged=%d", id, holds, cleaned, completed)
}

// Pause the replacement's own cancellation before dispatch, then optionally
// lose its real 204 reply. No test caller cancels or completes the query.
func (g *trinoRunningGate) cancellationProxy(t *testing.T, ctx context.Context, upstream *url.URL, id string, loseReply bool) (string, func()) {
	t.Helper()
	arrived, resume := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	var cancellations atomic.Int32
	var lost atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		r.Header["X-Forwarded-For"] = nil
		r.Host = upstream.Host
		r.Header.Set("Accept-Encoding", "identity")
	}
	var origin string
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method == "DELETE" && resp.Request.URL.Path == "/v1/query/"+id {
			if resp.StatusCode/100 != 2 {
				return fmt.Errorf("native cancellation HTTP %d", resp.StatusCode)
			}
			cancellations.Add(1)
			if loseReply && lost.CompareAndSwap(false, true) {
				resp.Body.Close()
				resp.StatusCode = http.StatusServiceUnavailable
				resp.Body = io.NopCloser(strings.NewReader(""))
				resp.ContentLength = 0
				resp.Header.Del("Content-Length")
			}
			return nil
		}
		if !strings.HasPrefix(resp.Request.URL.Path, "/v1/statement") {
			return nil
		}
		var page map[string]any
		decoder := json.NewDecoder(io.LimitReader(resp.Body, 2<<20))
		decoder.UseNumber()
		err := decoder.Decode(&page)
		resp.Body.Close()
		if err != nil {
			return err
		}
		if next, ok := page["nextUri"].(string); ok {
			u, err := url.Parse(next)
			if err != nil {
				return err
			}
			o, _ := url.Parse(origin)
			u.Host, u.Scheme = o.Host, o.Scheme
			page["nextUri"] = u.String()
		}
		wire, err := json.Marshal(page)
		resp.Body = io.NopCloser(bytes.NewReader(wire))
		resp.ContentLength = int64(len(wire))
		resp.Header.Del("Content-Length")
		return err
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" && r.URL.Path == "/v1/query/"+id {
			once.Do(func() { close(arrived) })
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	origin = server.URL
	t.Cleanup(func() {
		released.Do(func() { close(resume) })
		server.Close()
		if cancellations.Load() == 0 || lost.Load() != loseReply {
			t.Error("cancellation fault boundary missed", cancellations.Load(), lost.Load())
		}
	})
	return origin, func() {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatal("host never requested cancellation", ctx.Err())
		}
		released.Do(func() { close(resume) })
	}
}
