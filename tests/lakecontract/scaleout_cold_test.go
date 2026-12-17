package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

const coldWarehouse = "preflight_1792189264997283105"
const coldRootTable = "c_f30f79f534a1cc42c6e0f97b6797a1f133f54fd916b0e8250dfaa93a"

// One diagnostic, not another throughput run: four serial page executions on
// one reused reader, unchanged limits and current retained files. Phase-start
// logs survive a killed child. Replaying the same token must be deterministic.
func TestLakeScaleoutPageMemory(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_PAGE_MEMORY") != "1" {
		t.Skip("explicit repeated-page memory diagnosis")
	}
	clients, n := scaleoutClients(t)
	h := clients[0]
	q := layoutQueries(t, h)[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1]
	q.Limits.Rows = 1
	t.Logf("scaleout_boundary start unix_ms=%d population=%d replicas=1", time.Now().UnixMilli(), n)
	defer func() { t.Logf("scaleout_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	var p collectionapi.RecordPage
	b := h.expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
	if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000000" || p.Records[0].Raw != coldArrayRaw(0) || p.NextCursor == "" {
		t.Fatal("initial exact page")
	}
	cursor := p.NextCursor
	defer func() {
		h.expect("primary", "exhibitions", "POST", "/queries/pages/close", map[string]string{"cursor": cursor}, "", 204)
	}()
	for i := 0; i < 3; i++ {
		start := time.Now()
		b = h.expect("primary", "exhibitions", "POST", "/queries/pages/continue", map[string]string{"cursor": cursor}, "", 200)
		if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000001" || p.Records[0].Raw != coldArrayRaw(1) || p.NextCursor == "" {
			t.Fatal("exact replay", i)
		}
		t.Logf("page_replay iteration=%d elapsed_ms=%d", i, time.Since(start).Milliseconds())
	}
}

// Explicit bounded metadata-only maintenance of the inventoried test table.
// Existing CLI verifies complete v2 file statistics/sequences before commit;
// this independent reader additionally checks unchanged live file identities.
func TestLakeScaleoutManifestRepair(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCALEOUT_MANIFEST_REPAIR") != "1" {
		t.Skip("explicit retained manifest repair")
	}
	state := func() batchTableState {
		code, b := management(t, "GET", "/catalog/v1/config?warehouse="+coldWarehouse, nil)
		var cfg struct{ Defaults map[string]string }
		if code != 200 || json.Unmarshal(b, &cfg) != nil {
			t.Fatal("config")
		}
		code, b = management(t, "GET", "/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/generic/tables/"+coldRootTable, nil)
		var m struct {
			Location string `json:"metadata-location"`
			Metadata struct {
				Snapshot int64 `json:"current-snapshot-id"`
			}
		}
		if code != 200 || json.Unmarshal(b, &m) != nil {
			t.Fatal("metadata")
		}
		return batchTableState{path: m.Location, snapshot: m.Metadata.Snapshot, table: "lake.generic." + coldRootTable}
	}
	before := state()
	want := manifestLiveFiles(t, coldWarehouse, before)
	if len(want) != 1009 {
		t.Fatal("inventoried data files changed", len(want))
	}
	initial, final := 0, 0
	converged := false
	for i := 0; i < 40; i++ {
		r := compactRun(t, coldWarehouse, before.table, fmt.Sprintf("cold-manifests-20261018-%02d", i), "-kind", "manifests")
		if r.Replayed {
			t.Fatal("not a fresh experiment; inspect prior outcome")
		}
		if i == 0 {
			initial = r.PlannedManifests
		}
		final = r.PlannedManifests - r.RemovedManifests + r.AddedManifests
		if r.Noop {
			converged = true
			break
		}
	}
	if !converged || final*8 > initial {
		t.Fatal("bounded manifest reduction insufficient", initial, final)
	}
	after := state()
	if after.snapshot == before.snapshot || !reflect.DeepEqual(want, manifestLiveFiles(t, coldWarehouse, after)) || !reflect.DeepEqual(want, manifestLiveFiles(t, coldWarehouse, before)) {
		t.Fatal("file identity or old metadata changed")
	}
	t.Logf("cold_manifest_repair initial=%d final=%d unchanged_data_files=%d old_snapshot=%d new_snapshot=%d", initial, final, len(want), before.snapshot, after.snapshot)
}

func TestLakeScaleoutColdMaintenance(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_COLD_MAINTENANCE") != "1" {
		t.Skip("explicit cold metadata experiment")
	}
	clients, n := scaleoutClients(t)
	if len(clients) != 2 || clients[0].warehouse != coldWarehouse {
		t.Fatal("retained two-replica fixture required")
	}
	queries := layoutQueries(t, clients[0])
	q := queries[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1]
	q.Limits.Rows = 1
	var cursors []string
	defer func() {
		for _, cursor := range cursors {
			clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/close", map[string]string{"cursor": cursor}, "", 204)
		}
	}()
	startPage := func() string {
		var p collectionapi.RecordPage
		b := clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
		if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000000" || p.Records[0].Raw != coldArrayRaw(0) || p.NextCursor == "" {
			t.Fatal("initial exact page")
		}
		cursors = append(cursors, p.NextCursor)
		return p.NextCursor
	}
	meter := func() publicationReadCost {
		r, err := (&http.Client{Timeout: 3 * time.Second}).Get("http://127.0.0.1:19000/__qualification/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var cost publicationReadCost
		if r.StatusCode != 200 || json.NewDecoder(r.Body).Decode(&cost) != nil {
			t.Fatal("meter")
		}
		return cost
	}
	page := func(label, cursor string, replica int) (time.Duration, publicationReadCost) {
		before := meter()
		start := time.Now()
		b := clients[replica].expect("primary", "exhibitions", "POST", "/queries/pages/continue", map[string]string{"cursor": cursor}, "", 200)
		elapsed := time.Since(start)
		after := meter()
		cost := publicationReadCost{Requests: after.Requests - before.Requests, Download: after.Download - before.Download, ParquetBytes: after.ParquetBytes - before.ParquetBytes}
		var p collectionapi.RecordPage
		if json.Unmarshal(b, &p) != nil || len(p.Records) != 1 || p.Records[0].ID != "r000001" || p.Records[0].Raw != coldArrayRaw(1) || p.NextCursor == "" {
			t.Fatal("exact continuation", label)
		}
		wire, _ := json.Marshal(cost)
		t.Logf("cold_page label=%s replica=%d elapsed_ms=%d cost=%s", label, replica, elapsed.Milliseconds(), wire)
		return elapsed, cost
	}
	old := startPage()
	t.Logf("scaleout_boundary start unix_ms=%d population=%d replicas=2", time.Now().UnixMilli(), n)
	defer func() { t.Logf("scaleout_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	_, before := page("before", old, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	cmd := exec.CommandContext(ctx, "docker", "--context", "colima-json-qualification", "exec", "-w", "/src", "-e", "LAKE_SCALEOUT_MANIFEST_REPAIR=1", "lake-maintenance-handoff", "/tmp/scaleout-cold-test", "-test.run", "^TestLakeScaleoutManifestRepair$", "-test.v", "-test.timeout=140s")
	b, err := cmd.CombinedOutput()
	cancel()
	t.Logf("cold_maintenance_output\n%s", b)
	if err != nil {
		t.Fatal("bounded manifest repair failed", err)
	}
	// A graceful reader restart resets engine-local state without copying or
	// deleting its original guard. It does not flush shared bucket/OS caches.
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	b, err = exec.CommandContext(ctx, "docker", "--context", "colima-json-scaleout", "exec", "collection-scaleout-query-remote-1", "cat", "/sys/fs/cgroup/memory.events").CombinedOutput()
	cancel()
	if err != nil {
		t.Fatal("pre-restart memory evidence", err)
	}
	t.Logf("cold_pre_restart_memory %q", b)
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && (fields[0] == "max" || fields[0] == "oom" || fields[0] == "oom_kill") && fields[1] != "0" {
			t.Fatal("pre-restart cap event", line)
		}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 90*time.Second)
	b, err = exec.CommandContext(ctx, "docker", "--context", "colima-json-scaleout", "restart", "collection-scaleout-query-remote-1").CombinedOutput()
	cancel()
	if err != nil {
		t.Fatal("cold reader restart", err, string(b))
	}
	until := time.Now().Add(15 * time.Second)
	for {
		r, e := (&http.Client{Timeout: time.Second}).Get(strings.Split(os.Getenv("LAKE_SCALEOUT_ENDPOINTS"), ",")[1] + "/readyz")
		if e == nil {
			r.Body.Close()
			if r.StatusCode == 204 {
				break
			}
		}
		if time.Now().After(until) {
			t.Fatal("restart not ready")
		}
		time.Sleep(50 * time.Millisecond)
	}
	page("old_cursor_after_maintenance", old, 0)
	current := startPage()
	elapsed, after := page("after", current, 1)
	checkLayoutCurrent(t, clients[1], n, queries)
	if elapsed > 15*time.Second {
		t.Error("cold page lacks frozen five-second deadline headroom", elapsed)
	}
	if after.Requests*4 > before.Requests*3 {
		t.Error("less than 25 percent fewer cold bucket requests", before, after)
	}
	t.Log("cold_maintenance_exact original_cursor=preserved current_cursor=exact current_queries=3 data_files=unchanged")
}
