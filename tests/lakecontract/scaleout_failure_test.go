package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// Destructive only to the explicitly opted-in local qualification container.
// Does not delete/recreate containers, guards, cursors, fixtures or DB rows.
func TestLakeScaleoutFailure(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_FAILURE") != "1" {
		t.Skip("explicit local reader crash qualification")
	}
	clients, n := scaleoutClients(t)
	if len(clients) != 2 {
		t.Fatal("two replicas required")
	}
	const victim = "collection-scaleout-query-remote-1"
	docker := func(args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		b, err := exec.CommandContext(ctx, "docker", append([]string{"--context", "colima-json-scaleout"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("fixture Docker %v: %v %s", args, err, b)
		}
		return strings.TrimSpace(string(b))
	}
	guard := func() string {
		return docker("exec", victim, "stat", "-c", "%d:%i", "/var/lib/collection-runtime/guards")
	}
	originalGuard := guard()
	queries := layoutQueries(t, clients[0])
	var snapshots []collectionapi.QuerySnapshot
	defer func() {
		for _, s := range snapshots {
			clients[0].expect("primary", "exhibitions", "POST", "/queries/snapshots/close", map[string]string{"token": s.Token}, "", 204)
		}
	}()
	for _, q := range queries {
		var got collectionapi.Result
		b := clients[0].expect("primary", "exhibitions", "POST", "/queries/snapshots/start", q, "", 200)
		if json.Unmarshal(b, &got) != nil || got.Snapshot == nil {
			t.Fatal("retained snapshot missing")
		}
		snapshots = append(snapshots, *got.Snapshot)
		if err := gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got); err != nil {
			t.Fatal(err)
		}
	}
	q := queries[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1]
	q.Limits.Rows = 1
	var page collectionapi.RecordPage
	b := clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
	if json.Unmarshal(b, &page) != nil || len(page.Records) != 1 || page.Records[0].ID != "r000000" || page.Records[0].Raw != coldArrayRaw(0) || page.NextCursor == "" {
		t.Fatal("initial exact page")
	}
	cursor := page.NextCursor
	defer func() {
		clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/close", map[string]string{"cursor": cursor}, "", 204)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	fault := func(method string) int {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:19000/__qualification/fault", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var v struct{ Entered int }
		if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&v) != nil {
			t.Fatal("fault control failed", resp.StatusCode)
		}
		return v.Entered
	}
	var owner string
	db := clients[0].db
	if err := db.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1 AND guard->>'domain'='scaleout_remote'`, clients[0].warehouse).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	uses := func() int {
		t.Helper()
		var count int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND owner=$2`, clients[0].warehouse, owner).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	fault("POST")
	defer fault("DELETE")
	interrupted := make(chan error, 1)
	wire, _ := json.Marshal(map[string]any{"token": snapshots[0].Token, "query": queries[0]})
	go func() {
		read, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		_, err := volumeReplay(read, clients[1].server.URL, wire)
		interrupted <- err
	}()
	until := time.Now().Add(5 * time.Second)
	for fault("GET") == 0 {
		select {
		case err := <-interrupted:
			t.Fatal("victim completed before fault", err)
		default:
		}
		if time.Now().After(until) {
			t.Fatal("remote reader did not reach held bucket IO")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if uses() == 0 {
		t.Fatal("held request has no registered protection")
	}
	t.Logf("failure_registered owner=%s uses=%d guard=%s", owner, uses(), originalGuard)
	preKillMemory := docker("exec", victim, "cat", "/sys/fs/cgroup/memory.events")
	for _, line := range strings.Split(preKillMemory, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && (fields[0] == "max" || fields[0] == "oom" || fields[0] == "oom_kill") && fields[1] != "0" {
			t.Fatal("victim memory event before kill", line)
		}
	}
	t.Logf("failure_pre_kill_memory %q", preKillMemory)
	start := time.Now()
	t.Logf("scaleout_boundary start unix_ms=%d population=%d replicas=2", start.UnixMilli(), n)
	defer func() { t.Logf("scaleout_boundary end unix_ms=%d", time.Now().UnixMilli()) }()

	// Baseline cadence: three exact queries every four seconds, at 1..29 s.
	// All subsequent work goes to the survivor; no retry/catch-up traffic.
	results := make(chan scaleoutAnswer, 24)
	var wg sync.WaitGroup
	for wave := 0; wave < 8; wave++ {
		for k, q := range queries {
			wg.Add(1)
			go func(wave, k int, q collectionapi.Query) {
				defer wg.Done()
				out := scaleoutAnswer{Wave: wave, Mode: q.Plan.Mode}
				due := start.Add(time.Duration(1+wave*4) * time.Second)
				err := workloadWait(ctx, due)
				began := time.Now()
				out.LagMS = began.Sub(due).Milliseconds()
				if err == nil && out.LagMS > 250 {
					err = fmt.Errorf("read schedule lag")
				}
				if err == nil {
					out.Started = true
					wire, _ := json.Marshal(map[string]any{"token": snapshots[k].Token, "query": q})
					read, stop := context.WithTimeout(ctx, 20*time.Second)
					b, e := volumeReplay(read, clients[0].server.URL, wire)
					stop()
					err = e
					if err == nil {
						var got collectionapi.Result
						err = json.Unmarshal(b, &got)
						if err == nil {
							err = gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got)
						}
						out.Wrong = err != nil
					}
				}
				out.LatencyMS = time.Since(began).Milliseconds()
				if err != nil {
					out.Error = err.Error()
				}
				results <- out
			}(wave, k, q)
		}
	}
	docker("kill", "--signal", "KILL", victim)
	// Register cleanup immediately; restart retains the original named volume.
	restarted := false
	defer func() {
		if !restarted {
			docker("start", victim)
		}
	}()
	select {
	case err := <-interrupted:
		if err == nil {
			t.Fatal("killed request returned success")
		}
		t.Logf("failure_interrupted explicit_error=%v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("killed request did not fail promptly")
	}
	fault("DELETE")
	go func() { wg.Wait(); close(results) }()
	exact := 0
	for out := range results {
		wire, _ := json.Marshal(out)
		t.Logf("scaleout_answer %s", wire)
		if out.Error != "" {
			t.Errorf("survivor failed: %s", wire)
		} else {
			exact++
		}
	}
	if err := workloadWait(ctx, start.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	// Another host must not reclaim the original host's exited owner by time.
	if uses() == 0 {
		t.Fatal("remote protection retired without original-host recovery")
	}
	t.Logf("failure_survivor exact=%d expected=24 orphan_uses=%d", exact, uses())
	docker("start", victim)
	restarted = true
	until = time.Now().Add(15 * time.Second)
	for uses() != 0 {
		if time.Now().After(until) {
			t.Fatal("original-host recovery did not retire exited uses")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if guard() != originalGuard {
		t.Fatal("original guard inode changed")
	}
	var owners int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2`, clients[0].warehouse, owner).Scan(&owners); err != nil || owners != 0 {
		t.Fatal("dead owner not retired", owners, err)
	}
	until = time.Now().Add(15 * time.Second)
	for {
		r, e := (&http.Client{Timeout: time.Second}).Get(strings.Split(os.Getenv("LAKE_SCALEOUT_ENDPOINTS"), ",")[1] + "/readyz")
		if e == nil {
			r.Body.Close()
			if r.StatusCode == 204 {
				break
			}
		}
		if time.Now().After(until) {
			t.Fatal("restarted host not ready")
		}
		time.Sleep(50 * time.Millisecond)
	}
	b = clients[1].expect("primary", "exhibitions", "POST", "/queries/pages/continue", map[string]string{"cursor": cursor}, "", 200)
	page = collectionapi.RecordPage{}
	if json.Unmarshal(b, &page) != nil || len(page.Records) != 1 || page.Records[0].ID != "r000001" || page.Records[0].Raw != coldArrayRaw(1) || page.NextCursor == "" {
		t.Fatal("restart lost exact cross-host cursor")
	}
	cursor = page.NextCursor
	checkLayoutCurrent(t, clients[1], n, queries)
	t.Logf("failure_restart exact_current=3 exact_cursor_pages=2 guard_unchanged=true dead_owner_retired=true population=%d", n)
}
