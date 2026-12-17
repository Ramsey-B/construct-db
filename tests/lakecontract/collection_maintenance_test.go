//go:build linux

package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
)

// Each subtest uses the actual supervised image executable and its bundled
// compactor, not alternate worker wiring. Fresh synthetic records; no models.
func TestLakeCollectionMaintenance(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_MAINTENANCE") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("explicit hosted maintenance qualification")
	}
	for _, crash := range []bool{false, true} {
		name := "graceful_before_commit"
		if crash {
			name = "crash_after_commit"
		}
		t.Run(name, func(t *testing.T) { hostedMaintenance(t, crash) })
	}
}

func hostedMaintenance(t *testing.T, crash bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	warehouse, db, _, a, c := queueFixture(t)
	t.Log("warehouse=" + warehouse)
	for batch := 0; batch < 6; batch++ {
		var writes []lakerecords.Write
		for i := batch * 2; i < batch*2+2; i++ {
			writes = append(writes, newQueueWrite(t, a, c, fmt.Sprintf("r%02d", i), fmt.Sprintf(" {\"value\":%d,\"users\":[{\"id\":\"a\"},{\"id\":\"b\"}]} ", i)))
		}
		publishQueue(t, a, writes...)
	}
	before := batchState(t, warehouse)
	original := compactRows(t, warehouse, before)
	guard := privateReplicaGuard(t)
	options := replicaOptions{guardDirectory: guard, guardDomain: "maintenance_host", tenant: c.TenantID}
	disabled, stopDisabled := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	disabled.ready(replicaToken, c.CollectionID, nil)
	if _, err := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 2, Kind: "manifests"}); err != nil {
		t.Fatal(err)
	}
	untouched := func() {
		t.Helper()
		time.Sleep(150 * time.Millisecond) // Several worker polls, no readiness/load exclusion.
		j, err := a.Maintenance(ctx, c)
		if err != nil || j.Complete || j.Base.Snapshot != 0 {
			t.Fatal("disabled role executed request", j, err)
		}
		var active bool
		if err := db.QueryRowContext(ctx, `SELECT active FROM lake_admission.maintenance WHERE namespace=$1`, warehouse).Scan(&active); err != nil || active {
			t.Fatal("disabled role claimed request", active, err)
		}
	}
	untouched()
	stopDisabled()
	readOptions := replicaOptions{guardDirectory: privateReplicaGuard(t), guardDomain: "maintenance_reader", tenant: c.TenantID, maintenanceWorker: "requested"}
	reader, stopReader := startCollectionReplicaWithOptions(t, warehouse, "none", readOptions)
	untouched()
	check := func(raw string) {
		t.Helper()
		if got := reader.expect(replicaToken, c.CollectionID, "GET", "/records/r00", nil, "", 200); string(got) != raw {
			t.Fatal("wrong original raw bytes", string(got))
		}
		// Direct queries explicitly bind the current published generation. Do not
		// reuse the pre-manifest header or wait for schema freshness. Like normal
		// callers, refresh once if a header publication races the direct request.
		for attempt := 0; attempt < 2; attempt++ {
			b := reader.expect(replicaToken, c.CollectionID, "POST", "/schema", map[string]any{}, "", 200)
			var g collectionapi.Schema
			if json.Unmarshal(b, &g) != nil || g.Generation < 1 {
				t.Fatal("published schema unavailable during maintenance", string(b))
			}
			q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			code, b := reader.call(replicaToken, c.CollectionID, "POST", "/queries/execute", q, "")
			if code == 409 && attempt == 0 {
				continue
			}
			var result collectionapi.Result
			if code != 200 || json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != 12 {
				t.Fatal("wrong exact HTTP count", code, string(b))
			}
			return
		}
		t.Fatal("published schema did not stabilize within one retry")
	}

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var armed, caught atomic.Bool
	commitRequest := func(r *http.Request) bool {
		return armed.Load() && r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/")
	}
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if !crash && commitRequest(r) && caught.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return false
			case <-ctx.Done():
				return false
			}
		}
		return true
	}, func(resp *http.Response) error {
		if crash && resp.StatusCode == 200 && commitRequest(resp.Request) && caught.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	options.catalogURL = strings.TrimSuffix(endpoint, "/catalog")
	options.maintenanceWorker = "requested"
	options.allowCrash = crash
	var supervisor *exec.Cmd
	options.started = func(cmd *exec.Cmd) { supervisor = cmd }
	_, stopWorker := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	waitJob := func() lakerecords.MaintenanceJob {
		t.Helper()
		for ctx.Err() == nil {
			j, err := a.Maintenance(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			if j.Complete {
				return j
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("hosted job did not finish", ctx.Err())
		return lakerecords.MaintenanceJob{}
	}
	first := waitJob()
	if first.Generation != 1 {
		t.Fatal("manifest prerequisite generation", first)
	}
	armed.Store(true)
	if _, err := a.RequestMaintenance(ctx, c, 1, lakerecords.MaintenanceSpec{Version: 2, Kind: "data", DataLayout: "larger-v1"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("data commit not reached", ctx.Err())
	}
	bound, err := a.Maintenance(ctx, c)
	if err != nil || bound.Complete || bound.Base.Snapshot == 0 {
		t.Fatal("missing immutable job", bound, err)
	}
	serving := maintenanceChildPID(t, supervisor.Process.Pid)
	compactor := maintenanceChildPID(t, serving)
	childFD, err := unix.PidfdOpen(compactor, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(childFD)
	defer unix.PidfdSendSignal(childFD, unix.SIGKILL, nil, 0)
	var owner string
	if err = db.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1 AND guard->>'domain'='maintenance_host'`, warehouse).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	assertLive := func() {
		t.Helper()
		var owners, uses int
		err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2),(SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1 AND owner=$2)`, warehouse, owner).Scan(&owners, &uses)
		if err != nil || owners != 1 || uses < 1 {
			t.Fatal("live compactor protection missing", owners, uses, err)
		}
	}
	assertLive()
	check(" {\"value\":0,\"users\":[{\"id\":\"a\"},{\"id\":\"b\"}]} ")
	const replacement = " {\"value\":1000,\"users\":[]} "
	m := reader.write(replicaToken, c.CollectionID, "r00", replacement, false)
	var committed int64
	if crash {
		committed = batchState(t, warehouse).snapshot
		if committed == bound.Base.Snapshot {
			t.Fatal("fault did not follow catalog commit")
		}
		if err := unix.Kill(serving, unix.SIGKILL); err != nil {
			t.Fatal(err)
		}
		stopWorker() // Reap supervisor; surviving compactor still owns guard.
		assertLive()
	} else {
		stopWorker() // Serve cancels worker, reaps child, then closes ports.
		fds := []unix.PollFd{{Fd: int32(childFD), Events: unix.POLLIN}}
		if n, err := unix.Poll(fds, 0); err != nil || n != 1 {
			t.Fatal("graceful shutdown left live compactor", n, err)
		}
		unblock()
	}
	current, err := a.Maintenance(ctx, c)
	if err != nil || current.Generation != bound.Generation || current.Base != bound.Base || current.Spec != bound.Spec || current.Operation != bound.Operation || current.Complete {
		t.Fatal("interruption changed unresolved job", current, err)
	}
	options.allowCrash = false
	_, stopRestart := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	if crash {
		// Observe an automatic recovery tick while the orphan is still doing I/O.
		time.Sleep(1100 * time.Millisecond)
		assertLive()
		unblock()
	}
	finished := waitJob()
	if finished.Generation != bound.Generation || finished.Base != bound.Base || finished.Operation != bound.Operation || finished.Spec != bound.Spec || finished.Result.Noop || crash && finished.Result.Snapshot != committed {
		t.Fatal("recovery changed job or failed marker replay", finished)
	}
	state := batchState(t, warehouse)
	state.snapshot = finished.Result.Snapshot
	if !reflect.DeepEqual(original, compactRows(t, warehouse, state)) {
		t.Fatal("rewrite changed full-column evidence")
	}
	reader.ready(replicaToken, c.CollectionID, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	check(replacement)
	stopRestart()
	stopReader()
	for ctx.Err() == nil {
		var remaining int
		if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1)+(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1)+(SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1)`, warehouse).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			t.Logf("PASS: roles, hosted manifest+larger rewrite, concurrent HTTP raw/count/admission, immutable restart, full-column preservation, no live owners/uses; crash=%t result=%d", crash, finished.Result.Snapshot)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("host shutdown leaked owner/use", ctx.Err())
}

func maintenanceChildPID(t *testing.T, parent int) int {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("/proc", strconv.Itoa(parent), "task", "*", "children"))
	if err != nil {
		t.Fatal(err)
	}
	var children []string
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err == nil { // Threads may exit while walking proc.
			children = append(children, strings.Fields(string(b))...)
		}
	}
	if len(children) != 1 {
		t.Fatal("expected exactly one child", parent, children)
	}
	pid, err := strconv.Atoi(children[0])
	if err != nil {
		t.Fatal(err)
	}
	return pid
}
