package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func handoffCommand(t *testing.T, warehouse, endpoint string, observe func(lakerecords.MaintenanceJob, []byte, error)) *lakerecords.MaintenanceCommand {
	t.Helper()
	code, b := management(t, "GET", "/catalog/v1/config?warehouse="+warehouse, nil)
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if code != 200 || json.Unmarshal(b, &cfg) != nil {
		t.Fatal("maintenance catalog config")
	}
	load, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, "http://catalog:8181/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/generic/tables")
	if err != nil {
		t.Fatal(err)
	}
	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "lake-compact"
	}
	cmd, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{ReuseProcess: os.Getenv("LAKE_MAINTENANCE_REUSE") == "1", Binary: binary, Catalog: endpoint, Warehouse: warehouse, Namespace: "generic", Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT=http://minio:9000", "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=lake-local", "LAKE_MAINTENANCE_S3_SECRET=lake-local-test-password", "GOMAXPROCS=2"), Observe: observe, Timing: func(total, first time.Duration) {
		if os.Getenv("LAKE_HANDOFF_RETAINED") != "" {
			t.Logf("LIFECYCLE_TIMING total_ns=%d first_output_ns=%d", total, first)
		}
	}}, load)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Close() })
	return cmd
}

type handoffHook struct {
	lakerecords.MaintenanceExecutor
	snapshot func(context.Context, jsonprofile.Collection) (lakerecords.MaintenanceBase, error)
	execute  func(context.Context, lakerecords.MaintenanceJob) (lakerecords.MaintenanceOutcome, error)
}

func (h handoffHook) Snapshot(ctx context.Context, c jsonprofile.Collection) (lakerecords.MaintenanceBase, error) {
	if h.snapshot != nil {
		return h.snapshot(ctx, c)
	}
	return h.MaintenanceExecutor.Snapshot(ctx, c)
}
func (h handoffHook) Execute(ctx context.Context, j lakerecords.MaintenanceJob) (lakerecords.MaintenanceOutcome, error) {
	if h.execute != nil {
		return h.execute(ctx, j)
	}
	return h.MaintenanceExecutor.Execute(ctx, j)
}

// Scheduling-only injection to avoid waiting through the ten-second crash delay.
// Does NOT clear active ownership, change the generation/base or bypass CAS.
func handoffReady(t *testing.T, db *sql.DB, warehouse string) {
	t.Helper()
	if _, err := db.Exec(`UPDATE lake_admission.maintenance SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
}

func requireHandoff(t *testing.T) {
	t.Helper()
	if os.Getenv("LAKE_INTEGRATION") == "1" && os.Getenv("LAKE_HANDOFF_LARGER") == "1" {
		return
	}
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MAINTENANCE_HANDOFF") != "1" || os.Getenv("LAKE_SCOPED_COMMIT") != "1" {
		t.Skip("explicit maintenance authority safety gate")
	}
}

func handoffSpec(kind string) lakerecords.MaintenanceSpec {
	if os.Getenv("LAKE_HANDOFF_LARGER") == "1" {
		if kind == "data" {
			return lakerecords.MaintenanceSpec{Version: 2, Kind: kind, DataLayout: "larger-v1"}
		}
		return lakerecords.MaintenanceSpec{Version: 2, Kind: "manifests"}
	}
	return lakerecords.MaintenanceSpec{Version: 1, Kind: kind}
}

func TestLakeLargerMaintenanceRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LARGER_WORKER") != "1" {
		t.Skip("explicit larger-worker qualification")
	}
	t.Setenv("LAKE_HANDOFF_LARGER", "1")
	for _, reuse := range []string{"0", "1"} {
		t.Run("reuse="+reuse, func(t *testing.T) {
			t.Setenv("LAKE_MAINTENANCE_REUSE", reuse)
			t.Run("handoff", TestLakeMaintenanceHandoff)
			t.Run("faults", TestLakeMaintenanceHandoffFaults)
		})
	}
}

func TestLakeMaintenanceHandoffUnpublished(t *testing.T) {
	requireHandoff(t)
	ctx := context.Background()
	_, _, _, a, c := queueFixture(t)
	w := newQueueWrite(t, a, c, "first", `{"value":1}`)
	if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
		t.Fatal(e)
	}
	if _, e := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "bucket-manifests"}); !errors.Is(e, lakerecords.ErrNotFound) {
		t.Fatal("unpublished collection reserved", e)
	}
	if j, e := a.Maintenance(ctx, c); e != nil || j.Generation != 0 {
		t.Fatal(j, e)
	}
	if found, e := a.Step(ctx); !found || e != nil {
		t.Fatal("first publication blocked", found, e)
	}
	waitReceipt(t, a, w, 1)
}

func TestLakeMaintenanceHandoff(t *testing.T) {
	requireHandoff(t)
	ctx := context.Background()
	warehouse, s, a, c, ids := scopedFixture(t, 1)
	db := queueControl(t)
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	spec := handoffSpec("data")
	j, err := a.RequestMaintenance(ctx, c, 0, spec)
	if err != nil || j.Generation != 1 {
		t.Fatal(j, err)
	}
	if replay, e := a.RequestMaintenance(ctx, c, 0, spec); e != nil || replay.Operation != j.Operation {
		t.Fatal("request response-loss replay", e)
	}
	if _, e := a.RequestMaintenance(ctx, c, 1, spec); !errors.Is(e, lakerecords.ErrBackpressure) {
		t.Fatal("second pending job accepted", e)
	}
	bad := spec
	if spec.Version == 1 {
		bad.Bucket = 1
	} else {
		bad = handoffSpec("bucket-manifests")
	}
	if _, e := a.RequestMaintenance(ctx, c, 0, bad); !errors.Is(e, lakerecords.ErrConflict) {
		t.Fatal("changed request accepted", e)
	}
	before := batchState(t, warehouse)
	held := compactRows(t, warehouse, before)
	interrupt := errors.New("injected interruption")
	if found, e := a.MaintenanceStep(ctx, handoffHook{MaintenanceExecutor: cmd, snapshot: func(context.Context, jsonprofile.Collection) (lakerecords.MaintenanceBase, error) {
		return lakerecords.MaintenanceBase{}, interrupt
	}}); !found || !errors.Is(e, interrupt) {
		t.Fatal(found, e)
	}
	w := newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 7))
	if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
		t.Fatal("admission blocked", e)
	}
	if found, e := a.Step(ctx); found || e != nil {
		t.Fatal("write bypassed unresolved maintenance", found, e)
	}
	// Different collection publishes normally while the first slot is active.
	other := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "independent"}
	if e := s.EnsureCollection(ctx, other); e != nil {
		t.Fatal(e)
	}
	publishQueue(t, a, newQueueWrite(t, a, other, "one", `{"independent":true}`))
	assertCompactRows(t, warehouse, before, held)
	handoffReady(t, db, warehouse)
	if _, e := a.MaintenanceStep(ctx, handoffHook{MaintenanceExecutor: cmd, execute: func(context.Context, lakerecords.MaintenanceJob) (lakerecords.MaintenanceOutcome, error) {
		return lakerecords.MaintenanceOutcome{}, interrupt
	}}); !errors.Is(e, interrupt) {
		t.Fatal(e)
	}
	j, err = a.Maintenance(ctx, c)
	if err != nil || j.Complete || j.Base.Snapshot != before.snapshot {
		t.Fatal("binding lost", j, err)
	}
	handoffReady(t, db, warehouse)
	fresh, e := lakerecords.NewAdmission(db, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if found, e := fresh.MaintenanceStep(ctx, cmd); !found || e != nil {
		t.Fatal(found, e)
	}
	done, e := fresh.Maintenance(ctx, c)
	if e != nil || !done.Complete || done.Result.Noop {
		t.Fatal("missing completion", done, e)
	}
	// Queue another maintenance request, but the waiting record MUST get a turn.
	_, e = fresh.RequestMaintenance(ctx, c, 1, handoffSpec("bucket-manifests"))
	if e != nil {
		t.Fatal(e)
	}
	if found, e := fresh.MaintenanceStep(ctx, cmd); found || e != nil {
		t.Fatal("maintenance starved waiting write", found, e)
	}
	if found, e := fresh.Step(ctx); !found || e != nil {
		t.Fatal(found, e)
	}
	waitReceipt(t, fresh, w, 2)
	if found, e := fresh.Step(ctx); found || e != nil {
		t.Fatal("queued maintenance bypassed", found, e)
	}
	if found, e := fresh.MaintenanceStep(ctx, cmd); !found || e != nil {
		t.Fatal(found, e)
	}
	if _, e := fresh.RequestMaintenance(ctx, c, 0, spec); !errors.Is(e, lakerecords.ErrConflict) {
		t.Fatal("retired generation resurrected", e)
	}
	// A delayed process may start after handoff, but can only replay its old job.
	current, e := cmd.Snapshot(ctx, c)
	if e != nil {
		t.Fatal(e)
	}
	if replay, e := cmd.Execute(ctx, j); e != nil || replay != done.Result {
		t.Fatal("late start replay", replay, e)
	}
	again, e := cmd.Snapshot(ctx, c)
	if e != nil || again != current {
		t.Fatal("late start published", again, e)
	}
	badJob := j
	badJob.Base.TableUUID = "00000000-0000-0000-0000-000000000000"
	if _, e := cmd.Execute(ctx, badJob); e == nil {
		t.Fatal("wrong UUID accepted")
	}
	badJob = j
	badJob.Spec = handoffSpec("bucket-manifests")
	if _, e := cmd.Execute(ctx, badJob); e == nil {
		t.Fatal("cross-kind marker accepted")
	}
	assertCompactRows(t, warehouse, before, held)
	got, e := s.Get(ctx, w.Key)
	if e != nil || string(got.Raw) != string(w.Raw) {
		t.Fatal("successor changed", e)
	}
	t.Log("reservation/binding interruptions, durable reconstruction, bounded slot, generation CAS, fairness, independent admission/collection/read and late start pass", warehouse)
}

func TestLakeMaintenanceHandoffFaults(t *testing.T) {
	requireHandoff(t)
	for _, kind := range []string{"data", "bucket-manifests"} {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/lost=%v", kind, lost), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
				defer cancel()
				warehouse, s, a, c, ids := scopedFixture(t, 1)
				db := queueControl(t)
				before := batchState(t, warehouse)
				held := compactRows(t, warehouse, before)
				_, err := a.RequestMaintenance(ctx, c, 0, handoffSpec(kind))
				if err != nil {
					t.Fatal(err)
				}
				var caught atomic.Int32
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
					if !lost && r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") && caught.CompareAndSwap(0, 1) {
						close(entered)
						select {
						case <-release:
						case <-ctx.Done():
						}
					}
					return true
				}, func(resp *http.Response) error {
					if lost && resp.Request.Method == "POST" && strings.Contains(resp.Request.URL.Path, "/tables/") && resp.StatusCode == 200 && caught.CompareAndSwap(0, 1) {
						resp.Body.Close()
						return errors.New("injected lost maintenance response")
					}
					return nil
				})
				old := handoffCommand(t, warehouse, endpoint, nil)
				clean := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
				done := make(chan error, 1)
				go func() { _, e := a.MaintenanceStep(ctx, old); done <- e }()
				if !lost {
					select {
					case <-entered:
					case e := <-done:
						t.Fatal("failed before barrier", e)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				} else {
					if e := <-done; e == nil || !strings.Contains(e.Error(), "unknown") {
						t.Fatal("lost outcome not retained", e)
					}
				}
				j, e := a.Maintenance(ctx, c)
				if e != nil || j.Complete || j.Base.Snapshot != before.snapshot {
					t.Fatal(j, e)
				}
				w := newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 9))
				if _, e = a.Submit(ctx, []lakerecords.Write{w}); e != nil {
					t.Fatal(e)
				}
				if found, e := a.Step(ctx); found || e != nil {
					t.Fatal("unresolved outcome released writer", found, e)
				}
				assertCompactRows(t, warehouse, before, held)
				handoffReady(t, db, warehouse)
				fresh, _ := lakerecords.NewAdmission(db, s, warehouse)
				if found, e := fresh.MaintenanceStep(ctx, clean); !found || e != nil {
					t.Fatal("recovery", found, e)
				}
				if found, e := fresh.Step(ctx); !found || e != nil {
					t.Fatal("successor", found, e)
				}
				waitReceipt(t, fresh, w, 2)
				if !lost {
					unblock()
					if e := <-done; e == nil || !strings.Contains(e.Error(), "snapshot conflict") {
						t.Fatal("old commit not fenced", e)
					}
				}
				got, e := s.Get(ctx, w.Key)
				if e != nil || string(got.Raw) != string(w.Raw) {
					t.Fatal("stale overwrite", e)
				}
				assertCompactRows(t, warehouse, before, held)
				completed, e := fresh.Maintenance(ctx, c)
				if e != nil || !completed.Complete || completed.Base != j.Base {
					t.Fatal(completed, e)
				}
				wrongBase := j
				wrongBase.Base.Snapshot++
				if _, e := clean.Execute(ctx, wrongBase); e == nil {
					t.Fatal("committed marker accepted against another base")
				}
				t.Log("same-job recovery, strict late CAS, held-cut and successor pass", warehouse)
			})
		}
	}
}

func TestLakeMaintenanceHandoffNoop(t *testing.T) {
	requireHandoff(t)
	ctx := context.Background()
	warehouse, _, a, c, ids := scopedFixture(t, 1)
	db := queueControl(t)
	schemaVersion := schemaRequestedVersion(t, db, warehouse, c)
	before := batchState(t, warehouse)
	for i := 0; i < 3; i++ {
		r := compactRun(t, warehouse, before.table, fmt.Sprintf("handoff-noop-seed-%d", i), "-kind", "bucket-manifests")
		if r.Noop {
			break
		}
		if i == 2 {
			t.Fatal("seed repair did not converge")
		}
	}
	before = batchState(t, warehouse)
	held := compactRows(t, warehouse, before)
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	_, err := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "bucket-manifests"})
	if err != nil {
		t.Fatal(err)
	}
	if found, e := a.MaintenanceStep(ctx, cmd); !found || e != nil {
		t.Fatal(found, e)
	}
	j, e := a.Maintenance(ctx, c)
	if e != nil || !j.Complete || !j.Result.Noop || j.Result.Snapshot != before.snapshot {
		t.Fatal("no-op completion", j, e)
	}
	if again, e := cmd.Execute(ctx, j); e != nil || again != j.Result {
		t.Fatal("deterministic no-op retry", again, e)
	}
	if got := schemaRequestedVersion(t, db, warehouse, c); got != schemaVersion {
		t.Fatal("no-op maintenance enqueued schema work", got, schemaVersion)
	}
	publishQueue(t, a, newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 10)))
	if _, e := cmd.Execute(ctx, j); e == nil || !strings.Contains(e.Error(), "snapshot conflict") {
		t.Fatal("late no-op followed latest", e)
	}
	assertCompactRows(t, warehouse, before, held)
	t.Log("deterministic no-op, no extra snapshot and delayed-process base refusal pass", warehouse)
}

func TestLakeMaintenanceHandoffActiveBatch(t *testing.T) {
	requireHandoff(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	warehouse, s, a, c, ids := scopedFixture(t, 1)
	db := queueControl(t)
	w := newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 8))
	if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
		t.Fatal(e)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var caught atomic.Bool
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/transactions/commit") && caught.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return true
	}, nil)
	oldStore, _ := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
	old, _ := lakerecords.NewAdmission(db, oldStore, warehouse)
	done := make(chan error, 1)
	go func() { _, e := old.Step(ctx); done <- e }()
	select {
	case <-entered:
	case e := <-done:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, e := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data"}); e != nil {
		t.Fatal(e)
	}
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	if found, e := a.MaintenanceStep(ctx, cmd); found || e != nil {
		t.Fatal("maintenance bypassed active batch", found, e)
	}
	unblock()
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	waitReceipt(t, a, w, 2)
	if found, e := a.MaintenanceStep(ctx, cmd); !found || e != nil {
		t.Fatal(found, e)
	}
	got, e := s.Get(ctx, w.Key)
	if e != nil || string(got.Raw) != string(w.Raw) {
		t.Fatal("maintenance lost prior write", e)
	}
	t.Log("unresolved active record batch takes precedence over queued maintenance", warehouse)
}

func TestLakeMaintenanceHandoffWorker(t *testing.T) {
	requireHandoff(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	warehouse, _, a, c, _ := scopedFixture(t, 1)
	db := queueControl(t)
	schemaVersion := schemaRequestedVersion(t, db, warehouse, c)
	if _, e := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data"}); e != nil {
		t.Fatal(e)
	}
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	workerCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- a.RunMaintenance(workerCtx, cmd, 20*time.Millisecond, func(e error) { t.Log("maintenance recovery", e) })
	}()
	for {
		j, e := a.Maintenance(ctx, c)
		if e != nil {
			t.Fatal(e)
		}
		if j.Complete {
			if j.Result.Noop {
				t.Fatal("fixture must exercise source-changing maintenance")
			}
			break
		}
		if e := workloadWait(ctx, time.Now().Add(20*time.Millisecond)); e != nil {
			t.Fatal(e)
		}
	}
	stop()
	if e := <-done; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if got := schemaRequestedVersion(t, db, warehouse, c); got != schemaVersion+1 {
		t.Fatal("source-changing maintenance must notify schema exactly once", got, schemaVersion)
	}
	t.Log("automatic requested-job recovery and bounded shutdown pass", warehouse)
}
