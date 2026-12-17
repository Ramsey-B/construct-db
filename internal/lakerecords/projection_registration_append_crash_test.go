package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
)

type detachedCatalogResult struct {
	status int
	err    error
}

// disconnectProjectionAppender proves the catalog-side boundary that a kernel
// process guard cannot cover: the native HTTP client loses its connection while
// an accepted commit request remains independently deliverable. Recovery sends
// the same durable idempotency key; the late original request must replay that
// result without advancing the table a second time.
func disconnectProjectionAppender(t *testing.T, p *TrinoProjectionRegistrar, cut QueryCut, catalog, objects string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	target, _ := url.Parse(catalog)
	forward := httputil.NewSingleHostReverseProxy(target)
	direct := forward.Director
	forward.Director = func(r *http.Request) {
		direct(r)
		r.Header.Del("Accept-Encoding")
	}
	var proxyURL string
	forward.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method != http.MethodGet || !strings.HasSuffix(resp.Request.URL.Path, "/config") || resp.StatusCode != http.StatusOK {
			return nil
		}
		wire, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
		_ = resp.Body.Close()
		if err != nil || len(wire) > 1<<20 {
			return errors.Join(err, errors.New("invalid catalog config response"))
		}
		var config map[string]any
		if err = json.Unmarshal(wire, &config); err != nil {
			return err
		}
		overrides, _ := config["overrides"].(map[string]any)
		if overrides == nil {
			overrides = map[string]any{}
			config["overrides"] = overrides
		}
		overrides["uri"] = proxyURL + "/catalog"
		wire, err = json.Marshal(config)
		if err != nil {
			return err
		}
		resp.Body = io.NopCloser(bytes.NewReader(wire))
		resp.ContentLength = int64(len(wire))
		resp.Header.Set("Content-Length", fmt.Sprint(len(wire)))
		return nil
	}
	artifact := cut.tables["docs"].projectionArtifact
	if artifact == nil {
		t.Fatal("missing prepared artifact")
	}
	table := "prepared_" + hashString(p.remote.reader.admission.namespace + "\x00" + artifact.Location)[:54]
	var commits atomic.Int32
	var recovering atomic.Bool
	var observedMu sync.Mutex
	var observed []string
	firstAccepted := make(chan string, 1)
	secondAccepted := make(chan string, 1)
	release, late := make(chan struct{}), make(chan detachedCatalogResult, 1)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observedMu.Lock()
		observed = append(observed, r.Method+" "+r.URL.Path+" key="+r.Header.Get("Idempotency-Key"))
		observedMu.Unlock()
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/tables/"+table) {
			key := r.Header.Get("Idempotency-Key")
			if key == "" {
				http.Error(w, "missing durable idempotency key", http.StatusBadRequest)
				return
			}
			if !recovering.Load() {
				if commits.Add(1) == 1 {
					body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
					if err != nil {
						http.Error(w, "fixture request", 500)
						return
					}
					firstAccepted <- key
					destination := target.ResolveReference(r.URL)
					headers := r.Header.Clone()
					go func() {
						<-release
						req, requestErr := http.NewRequestWithContext(context.Background(), http.MethodPost, destination.String(), bytes.NewReader(body))
						if requestErr != nil {
							late <- detachedCatalogResult{err: requestErr}
							return
						}
						req.Header = headers
						resp, requestErr := http.DefaultClient.Do(req)
						if resp != nil {
							_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
							_ = resp.Body.Close()
							late <- detachedCatalogResult{status: resp.StatusCode, err: requestErr}
							return
						}
						late <- detachedCatalogResult{err: requestErr}
					}()
				}
				// Disconnect the native caller after retaining a complete independent
				// request. Disconnect every transport retry by this process too; only
				// a later durable recovery invocation may reach the catalog.
				if hijacker, ok := w.(http.Hijacker); ok {
					connection, _, hijackErr := hijacker.Hijack()
					if hijackErr == nil {
						_ = connection.Close()
						return
					}
				}
				http.Error(w, "injected native disconnect", http.StatusBadGateway)
				return
			}
			secondAccepted <- key
		}
		forward.ServeHTTP(w, r)
	}))
	proxyURL = proxy.URL
	defer proxy.Close()

	register, err := NewBulkExistingPageCommand(MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: proxy.URL + "/catalog", Warehouse: "trino-summary", Namespace: p.remote.reader.admission.namespace, Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT="+objects, "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test")})
	if err != nil {
		t.Fatal(err)
	}
	fault, err := NewTrinoProjectionRegistrar(p.remote, register, p.receipts, p.deleter, p.cleanMetadata)
	if err != nil {
		t.Fatal(err)
	}
	if ready, prepareErr := fault.Prepare(ctx, cut, "docs"); ready || prepareErr == nil {
		observedMu.Lock()
		requests := append([]string(nil), observed...)
		observedMu.Unlock()
		t.Fatal("disconnected native commit reported success", ready, prepareErr, table, requests)
	}
	recovering.Store(true)
	var first string
	select {
	case first = <-firstAccepted:
	case <-ctx.Done():
		t.Fatal("detached commit was not captured", ctx.Err())
	}
	if ready, prepareErr := fault.Prepare(ctx, cut, "docs"); !ready || prepareErr != nil {
		t.Fatal("idempotent recovery did not publish", ready, prepareErr)
	}
	var second string
	select {
	case second = <-secondAccepted:
	case <-ctx.Done():
		t.Fatal("recovery commit was not observed", ctx.Err())
	}
	if first == "" || second != first {
		t.Fatal("catalog retry changed idempotency identity", first, second)
	}
	var wire []byte
	if err = p.remote.reader.admission.control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, p.remote.reader.admission.namespace, cut.tables["docs"].projectionArtifact.Location).Scan(&wire); err != nil {
		t.Fatal(err)
	}
	var saved projectionRegistration
	if json.Unmarshal(wire, &saved) != nil || !saved.Ready {
		t.Fatal("recovered root not ready")
	}
	before, exists, err := p.loadOwned(ctx, saved)
	if err != nil || !exists {
		t.Fatal("recovered native identity", exists, err)
	}
	close(release)
	select {
	case result := <-late:
		if result.err != nil || result.status != http.StatusOK {
			t.Fatal("late idempotent request did not replay", result.status, result.err)
		}
	case <-ctx.Done():
		t.Fatal("late catalog request did not terminate", ctx.Err())
	}
	after, exists, err := p.loadOwned(ctx, saved)
	if err != nil || !exists || after.SnapshotID != before.SnapshotID || after.MetadataLocation != before.MetadataLocation {
		t.Fatal("late request advanced recovered table", before, after, exists, err)
	}
	t.Log("native client disconnected with an outstanding commit; same UUIDv7 recovery published once and the late request replayed without another snapshot")
}

type projectionAppendCrashInput struct {
	State                                                 projectionRegistration
	Namespace, ID, Pin, Binding, Origin, Catalog, Objects string
}

func killProjectionAppender(t *testing.T, p *TrinoProjectionRegistrar, cut QueryCut, catalog, objects string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	a := p.remote.reader.admission
	u, err := p.remote.reader.beginTrinoQuery(ctx, cut, p.remote.origin, hashString("interrupted native append"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.reserve(ctx, cut, "docs", u)
	if err != nil || s.Pending == nil {
		t.Fatal(s, err)
	}
	target, _ := url.Parse(catalog)
	forward := httputil.NewSingleHostReverseProxy(target)
	table := s.Table
	committing, release, completed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/tables/"+table) {
			close(committing)
			select {
			case <-release:
			case <-ctx.Done():
				http.Error(w, "fixture timeout", 504)
				return
			}
			forward.ServeHTTP(w, r)
			close(completed)
			return
		}
		forward.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	defer unblock()
	directory := t.TempDir()
	if err = os.Chmod(directory, 0700); err != nil {
		t.Fatal(err)
	}
	guard, err := OpenQueryProcessGuard(directory, "prepared_append_test")
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	in := projectionAppendCrashInput{s, a.namespace, u.id, u.pin, u.binding, u.origin, proxy.URL, objects}
	wire, _ := json.Marshal(in)
	cmd := exec.Command(os.Args[0], "-test.run=^TestProjectionAppenderCrashChild$")
	cmd.Env = append(os.Environ(), "PROJECTION_APPEND_CRASH="+string(wire))
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	process, err := a.StartQueryProcess(ctx, cmd, guard)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); unblock(); _ = process.Wait() }()
	select {
	case <-committing:
	case <-ctx.Done():
		t.Fatal("native registrar did not reach commit", ctx.Err())
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = process.Wait(); err == nil {
		t.Fatal("killed supervisor reported success")
	}
	// This permanently fences remote statements, not a still-live local child.
	if err = a.retireTrinoQuery(ctx, u.origin, u.id, p.remote.client.RetireRegistered); err != nil {
		t.Fatal(err)
	}
	if ready, e := p.Prepare(ctx, cut, "docs"); ready || !errors.Is(e, ErrBackpressure) {
		t.Fatal("live append allowed successor", ready, e)
	}
	recovery, err := guard.Recover(ctx, a, 8)
	if err != nil || recovery.Busy == 0 {
		t.Fatal("surviving native child not protected", recovery, err)
	}
	// Retirement must reject too, even if a reclaim attempt has been selected.
	var saved []byte
	if err = a.control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, s.Artifact.Location).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(saved, &s) != nil || s.AppendOwner == "" {
		t.Fatal("missing append owner")
	}
	tx, e := a.control.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = a.projectionAppendStopped(ctx, tx, s)
	_ = tx.Rollback()
	if !errors.Is(e, ErrBackpressure) {
		t.Fatal("live append retirement admitted", e)
	}
	unblock()
	select {
	case <-completed:
	case <-ctx.Done():
		t.Fatal("late native commit did not finish")
	}
	for {
		if _, err = guard.Recover(ctx, a, 8); err != nil {
			t.Fatal(err)
		}
		var exists bool
		if err = a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2)`, a.namespace, s.AppendOwner).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if !exists {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("native child did not release guard")
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err = p.checkpoint(ctx, u, s); err == nil {
		t.Fatal("late append checkpoint accepted")
	}
	t.Log("SIGKILLed append supervisor: native child survived, blocked retry/retirement, committed late, and recovered only after guard release")
}

func TestProjectionAppenderCrashChild(t *testing.T) {
	wire := os.Getenv("PROJECTION_APPEND_CRASH")
	if wire == "" {
		t.Skip("private process-kill helper")
	}
	var in projectionAppendCrashInput
	if json.Unmarshal([]byte(wire), &in) != nil {
		t.Fatal("invalid fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", os.Getenv("LAKE_TEST_CONTROL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a, err := NewProcessAdmission(db, &Store{}, in.Namespace, os.Getenv(QueryProcessOwnerEnv))
	if err != nil {
		t.Fatal(err)
	}
	register, err := NewBulkExistingPageCommand(MaintenanceCommandConfig{Binary: "/usr/local/bin/lake-compact", Catalog: in.Catalog + "/catalog", Warehouse: "trino-summary", Namespace: in.Namespace, Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT="+in.Objects, "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test")})
	if err != nil {
		t.Fatal(err)
	}
	p := &TrinoProjectionRegistrar{register: register}
	u := &trinoQueryUse{a: a, id: in.ID, pin: in.Pin, binding: in.Binding, origin: in.Origin}
	if err = p.appendPage(ctx, u, &in.State); err != nil {
		t.Fatal(err)
	}
}
