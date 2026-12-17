package lakecontract

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Deterministic concurrency barrier, not a saturated-throughput benchmark.
// Real worker/child/catalog commits; reads and write admission occur while the
// data commit is held. No expired lease or timeout authorizes a new snapshot.
func TestLakeLargerMaintenanceConcurrent(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LARGER_WORKER") != "1" {
		t.Skip("explicit larger-worker qualification")
	}
	t.Setenv("LAKE_MAINTENANCE_REUSE", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, _, store, a, c := queueFixture(t)
	for batch := 0; batch < 10; batch++ {
		var writes []lakerecords.Write
		for i := batch * 16; i < (batch+1)*16; i++ {
			payload := make([]byte, 64<<10)
			rand.New(rand.NewSource(int64(i))).Read(payload)
			raw := fmt.Sprintf(`{"value":%d,"payload":"%s"}`, i, hex.EncodeToString(payload))
			writes = append(writes, newQueueWrite(t, a, c, fmt.Sprintf("r%03d", i), raw))
		}
		publishQueue(t, a, writes...)
	}
	before := batchState(t, warehouse)
	heldColumns := compactRows(t, warehouse, before)
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ReuseEngine: true, ProtectCuts: true})
	held, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(context.Background(), held)
	catalog := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"value": {Path: []string{"value"}, Type: "integer"}}}}}
	check := func(cut lakerecords.QueryCut, sum string) {
		t.Helper()
		for _, mode := range []string{"count", "sum"} {
			plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: mode}
			if mode == "sum" {
				plan.SumField = "value"
			}
			got, e := reader.Execute(ctx, cut, catalog, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
			if e != nil || !got.Complete || got.Count != 160 || (mode == "sum" && (got.Sum == nil || *got.Sum != sum)) {
				t.Fatal("exact aggregate", mode, got, e)
			}
		}
	}
	check(held, "12720")
	// Manifest prerequisites use their own durable generation and existing caps.
	plain := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	if _, err = a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 2, Kind: "manifests"}); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.MaintenanceStep(ctx, plain); !worked || e != nil {
		t.Fatal("manifest prerequisite", worked, e)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var caught atomic.Bool
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") && caught.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return true
	}, nil)
	type observedResult struct {
		DataLayout       string
		InputBytes       int64
		RemovedDataFiles int
	}
	observed := make(chan observedResult, 1)
	command := handoffCommand(t, warehouse, endpoint, func(_ lakerecords.MaintenanceJob, b []byte, e error) {
		var r observedResult
		if e == nil && json.Unmarshal(b, &r) == nil {
			select {
			case observed <- r:
			default:
			}
		}
	})
	spec := lakerecords.MaintenanceSpec{Version: 2, Kind: "data", DataLayout: "larger-v1"}
	if _, err = a.RequestMaintenance(ctx, c, 1, spec); err != nil {
		t.Fatal(err)
	}
	workerCtx, stop := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	workerErrors := make(chan error, 8)
	go func() {
		workerDone <- a.RunMaintenance(workerCtx, command, 20*time.Millisecond, func(e error) {
			select {
			case workerErrors <- e:
			default:
			}
		})
	}()
	defer func() { unblock(); stop(); <-workerDone }()
	startQueueWorker(t, a)
	select {
	case <-entered:
	case e := <-workerErrors:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A held maintenance turn does not block reads or durable write admission.
	replacement := newQueueWrite(t, a, c, "r000", `{"value":1000}`)
	deleted := newQueueWrite(t, a, c, "r001", "")
	deleted.Delete = true
	inserted := newQueueWrite(t, a, c, "new", `{"value":2000}`)
	if _, err = a.Submit(ctx, []lakerecords.Write{replacement, deleted, inserted}); err != nil {
		t.Fatal("write admission during maintenance", err)
	}
	check(held, "12720")
	during, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal("current read capture blocked", err)
	}
	check(during, "12720")
	if err = reader.ReleaseCut(ctx, during); err != nil {
		t.Fatal(err)
	}
	unblock()
	waitUntil(t, func() bool {
		j, e := a.Maintenance(ctx, c)
		if e != nil {
			t.Fatal(e)
		}
		return j.Complete
	})
	for _, w := range []lakerecords.Write{replacement, deleted} {
		waitReceipt(t, a, w, 2)
	}
	waitReceipt(t, a, inserted, 1)
	select {
	case e := <-workerErrors:
		t.Fatal("unexpected maintenance retry", e)
	default:
	}
	select {
	case r := <-observed:
		if r.DataLayout != "larger-v1" || r.InputBytes <= 8<<20 || r.InputBytes > 28<<20 || r.RemovedDataFiles < 3 {
			t.Fatal("larger policy not exercised", r)
		}
		t.Logf("larger_worker_result %+v", r)
	default:
		t.Fatal("missing result")
	}
	check(held, "12720")
	current, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.ReleaseCut(context.Background(), current)
	check(current, "15719")
	for _, w := range []lakerecords.Write{replacement, inserted} {
		got, e := store.Get(ctx, w.Key)
		if e != nil || string(got.Raw) != string(w.Raw) {
			t.Fatal("current raw mismatch", e)
		}
	}
	assertCompactRows(t, warehouse, before, heldColumns)
	verifyLargerWorkerColumns(t, warehouse)
	t.Logf("larger_worker_concurrent warehouse=%s rows=160 aggregate_checks=10 writes=3 held_columns_exact=true", warehouse)
}

// Allows a read-only audit of an already completed fixture without repeating
// its writes, maintenance jobs or concurrency experiment.
func TestLakeLargerWorkerColumns(t *testing.T) {
	warehouse := os.Getenv("LAKE_LARGER_WORKER_VERIFY")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained read-only audit")
	}
	verifyLargerWorkerColumns(t, warehouse)
}

func verifyLargerWorkerColumns(t *testing.T, warehouse string) {
	t.Helper()
	ctx := context.Background()
	s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(queueControl(t), s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}
	j, e := a.Maintenance(ctx, c)
	if e != nil || !j.Complete || j.Generation != 2 || j.Spec != (lakerecords.MaintenanceSpec{Version: 2, Kind: "data", DataLayout: "larger-v1"}) || j.Result.Noop {
		t.Fatal("unexpected audit job", j, e)
	}
	head := batchState(t, warehouse)
	base, rewritten := head, head
	base.snapshot, rewritten.snapshot = j.Base.Snapshot, j.Result.Snapshot
	want, got := compactRows(t, warehouse, base), compactRows(t, warehouse, rewritten)
	if len(want) != 160 || !reflect.DeepEqual(want, got) {
		t.Fatal("worker rewrite changed native columns")
	}
	current := compactRows(t, warehouse, head)
	if len(current) != 161 {
		t.Fatal("physical population including tombstone", len(current))
	}
	for id, hash := range want {
		if id != "r000" && id != "r001" && current[id] != hash {
			t.Fatal("untouched current row changed", id)
		}
	}
	for id, raw := range map[string]string{"r000": `{"value":1000}`, "new": `{"value":2000}`} {
		r, e := s.Get(ctx, jsonprofile.RecordKey{Collection: c, RecordID: id})
		if e != nil || string(r.Raw) != raw {
			t.Fatal("current bytes", id, e)
		}
	}
	if _, e = s.Get(ctx, jsonprofile.RecordKey{Collection: c, RecordID: "r001"}); !errors.Is(e, lakerecords.ErrNotFound) {
		t.Fatal("deleted row returned", e)
	}
	t.Logf("larger_worker_columns warehouse=%s exact_rewrite_rows=160 untouched_current_rows=158 replacements=1 deletes=1 inserts=1 base=%d rewritten=%d current=%d", warehouse, j.Base.Snapshot, j.Result.Snapshot, head.snapshot)
}
