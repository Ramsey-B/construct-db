package lakecontract

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func coldCursorAfter(q collectionapi.Query, m acceptanceMutation) collectionapi.Query {
	q.Collections = append([]collectionapi.CollectionVersion(nil), q.Collections...)
	for i := range q.Collections {
		if q.Collections[i].Collection == m.col {
			q.Collections[i].After = []collectionapi.After{{RecordID: m.id, OperationID: m.op}}
		}
	}
	return q
}

func TestColdCursorReceiptBinding(t *testing.T) {
	q := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: "exhibitions", Generation: 1}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "exhibitions", Output: "exhibitions", Mode: "records"}}
	m := acceptanceMutation{col: "exhibitions", id: "r000001", op: "fixture-operation"}
	got := coldCursorAfter(q, m)
	if !collectionapi.ValidQueryBindings(jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}, got) || len(got.Collections[0].After) != 1 || len(got.After) != 0 || len(q.Collections[0].After) != 0 {
		t.Fatal("receipt must bind to its collection without modifying the old query")
	}
}

// Separate from the historical manifest-repair experiment: never rerun its
// operation prefix. A real replacement distinguishes old/current cursor cuts.
func TestLakeScaleoutColdCursors(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_COLD_CURSORS") != "1" {
		t.Skip("explicit cold cross-host cursor gate")
	}
	clients, n := scaleoutClients(t)
	if len(clients) != 2 || clients[0].warehouse != coldWarehouse {
		t.Fatal("retained two-replica fixture required")
	}
	queries := layoutQueries(t, clients[0])
	q := queries[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1]
	q.Limits.Rows = 1
	const victim = "collection-scaleout-query-remote-1"
	docker := func(args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		b, err := exec.CommandContext(ctx, "docker", append([]string{"--context", "colima-json-scaleout"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("fixture Docker failed: %v %s", err, b)
		}
		return strings.TrimSpace(string(b))
	}
	guard := docker("exec", victim, "stat", "-c", "%d:%i", "/var/lib/collection-runtime/guards")
	var cursors []string
	defer func() {
		for _, c := range cursors {
			clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/close", map[string]string{"cursor": c}, "", 204)
		}
	}()
	startPage := func() collectionapi.RecordPage {
		t.Helper()
		q = rebindLayoutQuery(t, clients[0], q)
		if !collectionapi.ValidQueryBindings(jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}, q) {
			t.Fatal("invalid test query binding")
		}
		b := clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
		var p collectionapi.RecordPage
		if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000000" || p.Records[0].Raw != coldArrayRaw(0) || p.NextCursor == "" {
			t.Fatal("initial exact page")
		}
		cursors = append(cursors, p.NextCursor)
		return p
	}
	page := func(label string, pinned collectionapi.RecordPage, raw string, cold bool) {
		t.Helper()
		began := time.Now()
		b := clients[1].expect("primary", "exhibitions", "POST", "/queries/pages/continue", map[string]string{"cursor": pinned.NextCursor}, "", 200)
		elapsed := time.Since(began)
		var p collectionapi.RecordPage
		if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000001" || p.Records[0].Raw != raw || p.NextCursor == "" || !reflect.DeepEqual(p.Collections, pinned.Collections) || p.ExpiresAt != pinned.ExpiresAt {
			t.Fatal("exact bytes or pinned source vector changed", label)
		}
		t.Logf("cold_cursor label=%s cold=%t exact=true elapsed_ms=%d", label, cold, elapsed.Milliseconds())
		if cold && elapsed > 15*time.Second {
			t.Error("cold continuation lacks five-second deadline headroom", label, elapsed)
		}
	}
	write := func(raw string) acceptanceMutation {
		t.Helper()
		m := clients[0].write("primary", "exhibitions", "r000001", raw, false)
		until := time.Now().Add(15 * time.Second)
		for {
			b := clients[0].expect("primary", "exhibitions", "GET", "/records/r000001/operations/"+m.op, nil, "", 200)
			var r collectionapi.Receipt
			if json.Unmarshal(b, &r) != nil || r.Revision != m.revision {
				t.Fatal("replacement receipt")
			}
			if r.Published {
				return m
			}
			if time.Now().After(until) {
				t.Fatal("replacement not published within 15 seconds")
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	t.Logf("scaleout_boundary start unix_ms=%d population=%d replicas=2", time.Now().UnixMilli(), n)
	defer func() { t.Logf("scaleout_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	old := startPage()
	original := coldArrayRaw(1)
	changed := original + "\n\t"
	// Defer restoration before admission, including uncertain/failed receipt paths.
	restored := false
	defer func() {
		if !restored {
			write(original)
		}
	}()
	m := write(changed)
	resume := os.Getenv("LAKE_SCALEOUT_COLD_CURSORS_RESUME") == "1"
	if resume {
		t.Log("resume unrun current/restart checks only; earlier cold-old latency failure is not rerun or regraded")
	} else {
		page("old_after_replacement", old, original, true)
	}
	q = coldCursorAfter(q, m)
	current := startPage()
	if reflect.DeepEqual(old.Collections, current.Collections) {
		t.Fatal("replacement did not change pinned source vector")
	}
	page("current_before_restart", current, changed, false)
	events := docker("exec", victim, "cat", "/sys/fs/cgroup/memory.events")
	t.Logf("cold_pre_restart_memory %q", events)
	for _, line := range strings.Split(events, "\n") {
		v := strings.Fields(line)
		if len(v) == 2 && (v[0] == "max" || v[0] == "oom" || v[0] == "oom_kill") && v[1] != "0" {
			t.Fatal("memory event before restart", line)
		}
	}
	docker("restart", victim)
	until := time.Now().Add(15 * time.Second)
	for {
		r, err := (&http.Client{Timeout: time.Second}).Get(strings.Split(os.Getenv("LAKE_SCALEOUT_ENDPOINTS"), ",")[1] + "/readyz")
		if err == nil {
			r.Body.Close()
			if r.StatusCode == 204 {
				break
			}
		}
		if time.Now().After(until) {
			t.Fatal("remote restart not ready")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if docker("exec", victim, "stat", "-c", "%d:%i", "/var/lib/collection-runtime/guards") != guard {
		t.Fatal("guard inode changed")
	}
	page("current_after_restart", current, changed, true)
	page("old_after_restart", old, original, false)
	write(original)
	restored = true
	checkLayoutCurrent(t, clients[1], n, queries)
	pages := 6
	if resume {
		pages--
	}
	t.Logf("cold_cursors_exact pages=%d current_queries=3 original_bytes_restored=true guard_preserved=true resume=%t", pages, resume)
}
