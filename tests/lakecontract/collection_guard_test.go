//go:build linux

package lakecontract

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"jsonstorage/internal/collectionapi"
)

func TestLakeCollectionGuardStartupRefusals(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("requires isolated Linux stack and serving binary")
	}
	warehouse := bootstrapLake(t)
	db := queueControl(t)
	guard := privateReplicaGuard(t)
	var good *exec.Cmd
	_, _ = startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{
		guardDirectory: guard, guardDomain: "startup", started: func(cmd *exec.Cmd) { good = cmd },
	})
	missing := filepath.Join(guard, "not_provisioned")
	public := t.TempDir()
	if err := os.Chmod(public, 0755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, command, key, value, message string }{
		{"missing", "supervise", "COLLECTION_GUARD_DIRECTORY", missing, "private host guard unavailable"},
		{"permissions", "supervise", "COLLECTION_GUARD_DIRECTORY", public, "private host guard unavailable"},
		{"domain", "supervise", "COLLECTION_GUARD_DOMAIN", "not-a-valid-domain", "private host guard unavailable"},
		{"forged_owner", "serve", "LAKE_QUERY_PROCESS_OWNER", strings.Repeat("a", 48), "admission configuration failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Getenv("LAKE_COLLECTION_BINARY"), tc.command)
			cmd.Env = append(append([]string(nil), good.Env...), tc.key+"="+tc.value)
			out, err := cmd.CombinedOutput()
			if err == nil || ctx.Err() != nil || !strings.Contains(string(out), tc.message) {
				t.Fatalf("startup refusal: err=%v output=%s", err, out)
			}
		})
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing guard directory recreated", err)
	}
	var owners int
	if err := db.QueryRow(`SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1`, warehouse).Scan(&owners); err != nil || owners != 1 {
		t.Fatal("rejected startups created owners", owners, err)
	}
	t.Log("PASS: missing/private-mode/domain/forged-owner refusals; no fallback, recreation or extra owner")
}

// Deliberately hold actual S3 IO after a real HTTP request registered execution.
// Kill the supervisor first: surviving child IO must remain protected even when
// a replacement supervisor recovers the original directory. Only child exit can
// retire that use. This is same-kernel lifecycle evidence, not a load benchmark.
func TestLakeCollectionGuardRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("requires isolated Linux stack and serving binary")
	}
	warehouse := bootstrapLake(t)
	db := queueControl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	t.Log("warehouse=" + warehouse)
	guard := privateReplicaGuard(t)
	backgroundGuard := privateReplicaGuard(t)
	survivor, _ := startCollectionReplicaWithOptions(t, warehouse, "all", replicaOptions{guardDirectory: backgroundGuard, guardDomain: "survivor"})
	const col = "guard-records"
	const raw = " {\"id\":\"one\",\"value\":9007199254740993,\"users\":[{\"id\":\"user-a\"}]} "
	m := survivor.write(replicaToken, col, "one", raw, false)
	survivor.ready(replicaToken, col, []collectionapi.After{{RecordID: "one", OperationID: m.op}})
	var unguarded int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1 AND guard IS NULL`, warehouse).Scan(&unguarded); err != nil || unguarded != 0 {
		t.Fatal("background created unguarded owner", unguarded, err)
	}

	upstream, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var hold atomic.Bool
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hold.Load() && r.Method == "GET" {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				return
			case <-release:
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(bucket.Close)
	var supervisor *exec.Cmd
	victim, stopVictim := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{
		guardDirectory: guard, guardDomain: "victim", s3Endpoint: bucket.URL,
		allowCrash: true, started: func(cmd *exec.Cmd) { supervisor = cmd },
	})
	// Linux records children on the launching OS thread, not necessarily the
	// process leader; Go may call fork/exec from any runtime thread.
	paths, err := filepath.Glob(filepath.Join("/proc", strconv.Itoa(supervisor.Process.Pid), "task", "*", "children"))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, path := range paths {
		children, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, strings.Fields(string(children))...)
	}
	if len(ids) != 1 {
		t.Fatal("expected one directly supervised child", ids)
	}
	pid, err := strconv.Atoi(ids[0])
	if err != nil {
		t.Fatal(err)
	}
	child, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.PidfdSendSignal(child, unix.SIGKILL, nil, 0); _ = unix.Close(child) })
	var owner string
	if err := db.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1 AND guard->>'domain'='victim'`, warehouse).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	hold.Store(true)
	requestDone := make(chan error, 1)
	go func() {
		req, e := http.NewRequestWithContext(ctx, "GET", victim.server.URL+"/v2/collections/"+col+"/records/one", nil)
		if e != nil {
			requestDone <- e
			return
		}
		req.Header.Set("Authorization", "Bearer "+replicaToken)
		resp, e := http.DefaultClient.Do(req)
		if e == nil {
			_, e = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		requestDone <- e
	}()
	select {
	case <-entered:
	case err := <-requestDone:
		t.Fatal("request completed before bucket pause", err)
	case <-time.After(10 * time.Second):
		t.Fatal("bucket IO not reached")
	}
	assertLive := func() {
		t.Helper()
		var owners, uses int
		err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2),(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND owner=$2)`, warehouse, owner).Scan(&owners, &uses)
		if err != nil || owners != 1 || uses < 1 {
			t.Fatalf("live owner/uses=%d/%d err=%v", owners, uses, err)
		}
	}
	assertLive()
	if err := supervisor.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	stopVictim() // Reap the killed supervisor, not the still-live child.
	_, stopReplacement := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{guardDirectory: guard, guardDomain: "victim"})
	// More than two automatic recovery passes, while the inherited lock is held.
	time.Sleep(2200 * time.Millisecond)
	assertLive()
	if got := survivor.expect(replicaToken, col, "GET", "/records/one", nil, "", 200); string(got) != raw {
		t.Fatal("surviving host returned incorrect bytes")
	}
	if err := unix.PidfdSendSignal(child, unix.SIGKILL, nil, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-requestDone:
		if err == nil {
			t.Fatal("killed request did not explicitly fail")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("killed request still pending")
	}
	until := time.Now().Add(10 * time.Second)
	for {
		var remaining int
		err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2)+(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND owner=$2)`, warehouse, owner).Scan(&remaining)
		if err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("original-host recovery did not retire exited reader")
		}
		time.Sleep(25 * time.Millisecond)
	}
	stopReplacement()
	files, err := filepath.Glob(filepath.Join(guard, "*.guard"))
	if err != nil || len(files) != 0 {
		t.Fatal("retired guard files remain", files, err)
	}
	restarted, _ := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{guardDirectory: guard, guardDomain: "victim"})
	if got := restarted.expect(replicaToken, col, "GET", "/records/one", nil, "", 200); string(got) != raw {
		t.Fatal("restarted host returned incorrect bytes")
	}
	t.Log("PASS: guarded background schema/publication, registered S3 read, supervisor death retains live child protection, surviving replica exact, child SIGKILL fails request, original-volume automatic retirement, exact restart")
}
