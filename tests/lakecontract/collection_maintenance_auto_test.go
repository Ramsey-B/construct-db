//go:build linux

package lakecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// No RequestMaintenance and no job/control-state writes by this test. All
// selection and workflow transitions come from the actual supervised hosts.
func TestLakeCollectionAutomaticMaintenance(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_AUTO_MAINTENANCE") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("explicit automatic-host qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	warehouse, db, _, a, c := queueFixture(t)
	t.Log("warehouse=" + warehouse)
	for i := 0; i < 40; i++ {
		publishQueue(t, a, newQueueWrite(t, a, c, fmt.Sprintf("r%02d", i), fmt.Sprintf(" {\"value\":%d,\"users\":[{\"id\":\"a\"},{\"id\":\"b\"}]} ", i)))
	}
	before := batchState(t, warehouse)
	original := compactRows(t, warehouse, before)
	bootstrap, stopBootstrap := startCollectionReplicaWithOptions(t, warehouse, "all", replicaOptions{tenant: c.TenantID, guardDirectory: privateReplicaGuard(t), guardDomain: "auto_bootstrap"})
	bootstrap.ready(replicaToken, c.CollectionID, nil)
	stopBootstrap()
	reader, stopReader := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{tenant: c.TenantID, maintenanceWorker: "automatic", guardDirectory: privateReplicaGuard(t), guardDomain: "auto_reader"})
	if j, err := a.Maintenance(ctx, c); err != nil || j.Generation != 0 {
		t.Fatal("API-only selected work", j, err)
	}
	checkCount := func(want int64) {
		t.Helper()
		for retry := 0; retry < 2; retry++ {
			b := reader.expect(replicaToken, c.CollectionID, "POST", "/schema", map[string]any{}, "", 200)
			var g collectionapi.Schema
			if json.Unmarshal(b, &g) != nil || g.Generation < 1 {
				t.Fatal("published schema unavailable", string(b))
			}
			q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "count"}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			code, b := reader.call(replicaToken, c.CollectionID, "POST", "/queries/execute", q, "")
			if code == 409 && retry == 0 {
				continue
			}
			var result collectionapi.Result
			if code != 200 || json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != want {
				t.Fatal("exact count", code, string(b), want)
			}
			return
		}
		t.Fatal("header changed twice")
	}
	manifestEntered, dataEntered := make(chan struct{}), make(chan struct{})
	manifestRelease, dataRelease := make(chan struct{}), make(chan struct{})
	var releaseManifestOnce, releaseDataOnce sync.Once
	releaseManifest := func() { releaseManifestOnce.Do(func() { close(manifestRelease) }) }
	releaseData := func() { releaseDataOnce.Do(func() { close(dataRelease) }) }
	defer releaseManifest()
	defer releaseData()
	var stage atomic.Int32
	stage.Store(1)
	var manifestCaught, dataCaught, dataReply atomic.Bool
	firstData := make(chan int64, 1)
	isCommit := func(r *http.Request) bool { return r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") }
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if stage.Load() == 2 && isCommit(r) && dataCaught.CompareAndSwap(false, true) {
			close(dataEntered)
			select {
			case <-dataRelease:
			case <-ctx.Done():
				return false
			case <-r.Context().Done():
				return false
			}
		}
		return true
	}, func(resp *http.Response) error {
		if resp.StatusCode != 200 || !isCommit(resp.Request) {
			return nil
		}
		if stage.Load() == 1 && manifestCaught.CompareAndSwap(false, true) {
			close(manifestEntered)
			select {
			case <-manifestRelease:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		}
		if stage.Load() == 2 && dataCaught.Load() && dataReply.CompareAndSwap(false, true) {
			b, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(b))
			var wire struct {
				Metadata struct {
					Current int64 `json:"current-snapshot-id"`
				} `json:"metadata"`
			}
			if err != nil || len(b) > 8<<20 || json.Unmarshal(b, &wire) != nil || wire.Metadata.Current <= 0 {
				return fmt.Errorf("invalid commit evidence")
			}
			firstData <- wire.Metadata.Current
		}
		return nil
	})
	options := replicaOptions{tenant: c.TenantID, maintenanceWorker: "automatic", catalogURL: strings.TrimSuffix(endpoint, "/catalog"), guardDirectory: privateReplicaGuard(t), guardDomain: "auto_first"}
	_, stopFirst := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	select {
	case <-manifestEntered:
	case <-ctx.Done():
		t.Fatal("automatic manifest not reached", ctx.Err())
	}
	j, err := a.Maintenance(ctx, c)
	if err != nil || j.Generation != 1 || j.Spec.Kind != "manifests" || j.Complete {
		t.Fatal("prerequisite not durably queued", j, err)
	}
	var phase string
	var generation int64
	if err = db.QueryRowContext(ctx, `SELECT phase,generation FROM lake_admission.maintenance_selection WHERE namespace=$1`, warehouse).Scan(&phase, &generation); err != nil || phase != "manifests" || generation != 1 {
		t.Fatal("checkpoint/job split", phase, generation, err)
	}
	stopFirst() // Commit succeeded; lost response must replay same job after restart.
	stage.Store(2)
	releaseManifest()
	_, stopRestart := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	otherOptions := options
	otherOptions.guardDirectory, otherOptions.guardDomain = privateReplicaGuard(t), "auto_second"
	_, stopOther := startCollectionReplicaWithOptions(t, warehouse, "all", otherOptions)
	select {
	case <-dataEntered:
	case <-ctx.Done():
		t.Fatal("automatic data not reached", ctx.Err())
	}
	j, err = a.Maintenance(ctx, c)
	if err != nil || j.Generation != 2 || j.Spec.DataLayout != "larger-v1" || j.Complete {
		t.Fatal("duplicate or missing phase", j, err)
	}
	checkCount(40)
	if raw := reader.expect(replicaToken, c.CollectionID, "GET", "/records/r00", nil, "", 200); string(raw) != " {\"value\":0,\"users\":[{\"id\":\"a\"},{\"id\":\"b\"}]} " {
		t.Fatal("raw changed before rewrite", string(raw))
	}
	replacement := reader.write(replicaToken, c.CollectionID, "r00", " {\"value\":1000,\"users\":[]} ", false)
	deleted := reader.write(replicaToken, c.CollectionID, "r01", "", true)
	inserted := reader.write(replicaToken, c.CollectionID, "new", `{"value":2000}`, false)
	// The second host must not reuse or replace the unresolved slot.
	if current, e := a.Maintenance(ctx, c); e != nil || current.Generation != j.Generation || current.Base != j.Base || current.Operation != j.Operation {
		t.Fatal("competing selector changed active job", current, e)
	}
	releaseData()
	var rewritten int64
	select {
	case rewritten = <-firstData:
	case <-ctx.Done():
		t.Fatal("data result not observed", ctx.Err())
	}
	state := batchState(t, warehouse)
	state.snapshot = rewritten
	if !reflect.DeepEqual(original, compactRows(t, warehouse, state)) {
		t.Fatal("first rewrite changed full-column data")
	}
	var after []collectionapi.After
	for _, m := range []acceptanceMutation{replacement, deleted, inserted} {
		after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
	}
	reader.ready(replicaToken, c.CollectionID, after)
	checkCount(40)
	reader.expect(replicaToken, c.CollectionID, "GET", "/records/r01", nil, "", 404)
	for _, m := range []acceptanceMutation{replacement, inserted} {
		if raw := reader.expect(replicaToken, c.CollectionID, "GET", "/records/"+m.id, nil, "", 200); string(raw) != m.raw {
			t.Fatal("write lost", m.id)
		}
	}
	waitSettled := func(minGeneration int64) int64 {
		t.Helper()
		for ctx.Err() == nil {
			job, e := a.Maintenance(ctx, c)
			if e != nil {
				t.Fatal(e)
			}
			if e = db.QueryRowContext(ctx, `SELECT phase,generation FROM lake_admission.maintenance_selection WHERE namespace=$1`, warehouse).Scan(&phase, &generation); e != nil {
				t.Fatal(e)
			}
			if job.Complete && job.Generation >= minGeneration && phase == "" && generation == 0 {
				return job.Generation
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("automatic workflow did not settle", ctx.Err())
		return 0
	}
	settled := waitSettled(4) // >32 input files requires another bounded rewrite.
	if settled != 4 {
		t.Fatal("duplicate or unexpected generations", settled)
	}
	// Eight distinct normal HTTP publication batches create new layout pressure.
	for i := 0; i < 8; i++ {
		m := reader.write(replicaToken, c.CollectionID, fmt.Sprintf("later%d", i), `{"value":10}`, false)
		reader.ready(replicaToken, c.CollectionID, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	}
	settled = waitSettled(6)
	if settled != 6 {
		t.Fatal("new write cycle duplicated", settled)
	}
	checkCount(48)
	final := batchState(t, warehouse)
	files, e := strconv.Atoi(final.summary["total-data-files"])
	if e != nil || files >= 8 {
		t.Fatal("small file pressure did not fall", files, e)
	}
	stopRestart()
	stopOther()
	_, stopIdle := startCollectionReplicaWithOptions(t, warehouse, "all", options)
	// Wait through a genuine sixty-second audit, not a modified scheduler clock.
	var initialAttempt int64
	if e = db.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.maintenance_selection WHERE namespace=$1`, warehouse).Scan(&initialAttempt); e != nil {
		t.Fatal(e)
	}
	for ctx.Err() == nil {
		var attempt int64
		var finished bool
		if e = db.QueryRowContext(ctx, `SELECT attempt,claimed_until='-infinity'::timestamptz FROM lake_admission.maintenance_selection WHERE namespace=$1`, warehouse).Scan(&attempt, &finished); e != nil {
			t.Fatal(e)
		}
		job, e := a.Maintenance(ctx, c)
		if e != nil || job.Generation != settled || !job.Complete {
			t.Fatal("unchanged layout churn after restart", job, e)
		}
		if attempt > initialAttempt && finished {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("idle audit missing", ctx.Err())
	}
	time.Sleep(750 * time.Millisecond)
	if job, e := a.Maintenance(ctx, c); e != nil || job.Generation != settled || !job.Complete {
		t.Fatal("idle audit enqueued rewrite", job, e)
	}
	checkCount(48)
	stopIdle()
	stopReader()
	var remaining int
	if e = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1)+(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1)+(SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1)`, warehouse).Scan(&remaining); e != nil || remaining != 0 {
		t.Fatal("leaked owners/uses", remaining, e)
	}
	t.Logf("PASS: automatic six-generation workflow, competing hosts, prerequisite restart, 40 all-column fingerprints, three concurrent mutations, eight later HTTP publications, exact 40/48 counts, actual idle audit after restart, %d final files, zero owners/uses", files)
}
