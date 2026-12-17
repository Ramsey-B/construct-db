package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type trinoProcessConfig struct{ DSN, Namespace, Endpoint, TablesURL string }

// Test-only process entry: the production queue/host runs unmodified. Configuration
// arrives on stdin; no model/cloud credentials or ambient application env inherited.
func TestTrinoSummaryProcessChild(t *testing.T) {
	if os.Getenv("TRINO_KILL_CHILD") != "1" {
		t.Skip("subprocess only")
	}
	var c trinoProcessConfig
	if err := json.NewDecoder(io.LimitReader(os.Stdin, 16384)).Decode(&c); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", c.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)
	a := &Admission{control: db, store: &Store{}, namespace: c.Namespace}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	h, err := NewTrinoSummaryHost(ctx, TrinoSummaryHostConfig{Admission: a, Endpoint: c.Endpoint, Catalog: "lake", Schema: c.Namespace, ControlCatalog: "control", TablesURL: c.TablesURL, HTTP: &http.Client{Timeout: 5 * time.Second}, PageSize: 1, Workers: 1, Lease: time.Second, TurnTimeout: 30 * time.Second, IdleDelay: 20 * time.Millisecond, ErrorDelay: 100 * time.Millisecond, AutomaticEnrollment: true, OnError: func(e error) { fmt.Fprintln(os.Stderr, e) }})
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Run(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoSummaryProcessKill(t *testing.T) {
	for _, mode := range []string{"committed_reply", "before_dispatch", "registered_reply", "assembly_create_reply", "assembly_append_reply", "scope_running_cancel", "scope_running_cancel_reply_lost"} {
		t.Run(mode, func(t *testing.T) { testTrinoSummaryPublicationParityMode(t, true, mode) })
	}
}

func buildTrinoProcessKillFixture(t *testing.T, ctx context.Context, a *Admission, tenant, tablesURL, mode string) (TrinoSummaryPlan, TrinoSummaryAssembly, PublishedCountSummaryProjection) {
	t.Helper()
	upstream, _ := url.Parse(os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		r.Header["X-Forwarded-For"] = nil
		r.Header.Set("Accept-Encoding", "identity")
		r.Host = upstream.Host
	}
	proxy.ErrorLog = log.New(io.Discard, "", 0)
	arrived, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var posts atomic.Int32
	var gets atomic.Int32
	var selectedPosts atomic.Int32
	var selectedQuery atomic.Value
	assemblyFault := mode == "assembly_create_reply" || mode == "assembly_append_reply"
	runningFault := strings.HasPrefix(mode, "scope_running_")
	var gate *trinoRunningGate
	if runningFault {
		gate = newTrinoRunningGate(t, ctx, a)
	}
	type selectedRequest struct{}
	var proxyURL string
	pause := func() {
		once.Do(func() {
			close(arrived)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		})
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		if !strings.HasPrefix(resp.Request.URL.Path, "/v1/statement") {
			return nil
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		if err != nil {
			return err
		}
		var page map[string]any
		// Preserve 64-bit snapshot IDs in intervening planner result pages. The
		// proxy changes continuation URLs, never the engine's numeric payload.
		decoder := json.NewDecoder(bytes.NewReader(b))
		decoder.UseNumber()
		if err = decoder.Decode(&page); err != nil {
			return err
		}
		if mode == "registered_reply" && resp.Request.Method == "POST" {
			pause()
		}
		if resp.Request.Method == "POST" && (runningFault || resp.Request.Context().Value(selectedRequest{}) == true) {
			id, ok := page["id"].(string)
			if !ok || id == "" {
				return fmt.Errorf("selected assembly registration missing query ID")
			}
			selectedQuery.Store(id)
		}
		if next, ok := page["nextUri"].(string); ok {
			u, e := url.Parse(next)
			if e != nil {
				return e
			}
			origin, _ := url.Parse(proxyURL)
			u.Host, u.Scheme = origin.Host, origin.Scheme
			page["nextUri"] = u.String()
		} else if page["updateCount"] != nil && page["error"] == nil {
			if mode == "committed_reply" || (assemblyFault && selectedQuery.Load() != nil && page["id"] == selectedQuery.Load()) {
				pause()
			}
		}
		b, err = json.Marshal(page)
		resp.Body = io.NopCloser(bytes.NewReader(b))
		resp.ContentLength = int64(len(b))
		resp.Header.Del("Content-Length")
		return err
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/v1/statement/") {
			gets.Add(1)
		}
		if r.Method == "POST" && r.URL.Path == "/v1/statement" {
			n := posts.Add(1)
			if mode == "before_dispatch" && n == 1 {
				pause()
				return
			}
			if assemblyFault {
				wire, e := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
				if e != nil || len(wire) > 1<<20 {
					http.Error(w, "invalid bounded statement", 400)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(wire))
				statement := string(wire)
				verb := "CREATE TABLE "
				if mode == "assembly_append_reply" {
					verb = "INSERT INTO "
				}
				if strings.HasPrefix(statement, verb) && strings.Contains(statement, `."tav_`) {
					selectedPosts.Add(1)
					r = r.WithContext(context.WithValue(r.Context(), selectedRequest{}, true))
				}
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	defer server.Close()
	defer close(resume)
	proxyURL = server.URL
	seedTrinoQueue(t, ctx, a, tenant)
	start := func(endpoint string) (*exec.Cmd, *bytes.Buffer) {
		t.Helper()
		exe, e := os.Executable()
		if e != nil {
			t.Fatal(e)
		}
		wire, _ := json.Marshal(trinoProcessConfig{DSN: os.Getenv("LAKE_POSTGRES_DSN"), Namespace: a.namespace, Endpoint: endpoint, TablesURL: tablesURL})
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestTrinoSummaryProcessChild$", "-test.v", "-test.timeout=100s")
		cmd.Env = []string{"TRINO_KILL_CHILD=1", "GOMAXPROCS=2"}
		cmd.Stdin = bytes.NewReader(wire)
		output := new(bytes.Buffer)
		cmd.Stdout, cmd.Stderr = output, output
		if e = cmd.Start(); e != nil {
			t.Fatal(e)
		}
		return cmd, output
	}
	first, output := start(proxyURL)
	waited := false
	defer func() {
		if !waited {
			_ = first.Process.Kill()
			_ = first.Wait()
		}
	}()
	if runningFault {
		gate.waitRunning(t, ctx, upstream.String(), &selectedQuery)
	} else {
		select {
		case <-arrived:
		case <-ctx.Done():
			_ = first.Process.Kill()
			_ = first.Wait()
			waited = true
			t.Fatal("fault boundary not reached", ctx.Err(), output.String())
		}
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := first.Wait(); err == nil {
		t.Fatal("worker did not die")
	}
	waited = true
	var killedID string
	if err := a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND state='executing'`, a.namespace).Scan(&killedID); err != nil {
		t.Fatal(err, output.String())
	}
	var holds, completed int
	if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, killedID).Scan(&holds); err != nil || holds != 4 {
		t.Fatal("kill lost source protection", holds, err)
	}
	if err := a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&completed); err != nil || completed != 0 {
		t.Fatal("kill acknowledged work", completed, err)
	}
	if assemblyFault {
		var pending int
		if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND query_id=$2 AND result IS NULL`, a.namespace, selectedQuery.Load()).Scan(&pending); err != nil || pending != 1 || selectedPosts.Load() != 1 {
			t.Fatal("assembly commit/receipt boundary not exercised", pending, selectedPosts.Load(), err)
		}
	}
	// Let leases expire naturally. No control-row edits, new Begin calls or manual
	// retirement by the test; the fresh process must discover and finish the work.
	recoveryEndpoint := upstream.String()
	var allowCancellation func()
	if runningFault {
		recoveryEndpoint, allowCancellation = gate.cancellationProxy(t, ctx, upstream, selectedQuery.Load().(string), mode == "scope_running_cancel_reply_lost")
	}
	second, secondOutput := start(recoveryEndpoint)
	defer func() {
		_ = second.Process.Kill()
		_ = second.Wait()
		if t.Failed() {
			t.Log(secondOutput.String())
		}
	}()
	if runningFault {
		gate.verifyProtectedTakeover(t, ctx, a, killedID, upstream.String(), selectedQuery.Load().(string))
		allowCancellation()
		gate.release(t)
	}
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		var done bool
		err := a.control.QueryRowContext(ctx, `SELECT requested=completed AND NOT EXISTS(SELECT 1 FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND NOT host_done) FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&done)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("process restart did not drain queue")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	published, err := a.CountSummaryProjection(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.TrinoSummaryPlan(ctx, published.Projection.SourceSet.ID)
	if err != nil {
		t.Fatal(err)
	}
	b, err := a.TrinoSummaryAssembly(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	s, err := a.TrinoSummaryAdmission(ctx, killedID)
	if err != nil {
		t.Fatal(err)
	}
	committed := mode == "committed_reply" || assemblyFault
	if committed && (p.Admission != killedID || s.State != "published") {
		t.Fatal("committed work not recovered", s)
	}
	if !committed && (p.Admission == killedID || s.State != "retired" || (!runningFault && gets.Load() != 0)) {
		t.Fatal("undispatched intent not safely retired", s)
	}
	if !assemblyFault && posts.Load() != 1 {
		t.Fatal("unexpected original submissions", posts.Load())
	}
	if assemblyFault {
		var reconciled bool
		if err := a.control.QueryRowContext(ctx, `SELECT COALESCE((result->>'reconciled_from_catalog')::boolean,false) FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND query_id=$2`, a.namespace, selectedQuery.Load()).Scan(&reconciled); err != nil || !reconciled {
			t.Fatal("assembly write was not recovered from catalog", err)
		}
	}
	if s.Cleaned != 4 {
		t.Fatal("recovery left source holds", s)
	}
	if runningFault {
		var proof trino.TerminalQuery
		var wire []byte
		if err := a.control.QueryRowContext(ctx, `SELECT terminal FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND query_id=$2`, a.namespace, selectedQuery.Load()).Scan(&wire); err != nil || json.Unmarshal(wire, &proof) != nil || !proof.Valid(selectedQuery.Load().(string)) {
			t.Fatal("running query retired without durable final evidence", string(wire), err)
		}
		want := "FAILED"
		if proof.State != want {
			t.Fatalf("terminal state=%s want=%s", proof.State, want)
		}
		t.Logf("in-flight query=%s state_at_kill=RUNNING terminal=%s final=%t retry=%s", proof.QueryID, proof.State, proof.Final, proof.RetryPolicy)
	}
	t.Logf("SIGKILL boundary=%s old_pid=%d replacement_pid=%d natural_lease_expiry=true holds_retained=%d queue_drained=true fixture=%s", mode, first.Process.Pid, second.Process.Pid, holds, a.namespace)
	return p, b, published
}
