//go:build linux

package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Fixed offered load, no manual maintenance request and no readiness barrier
// between scheduled reads. See the frozen protocol beside this test.
func TestLakeCollectionMaintenanceLoad(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MAINTENANCE_LOAD") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("explicit finite automatic-maintenance load qualification")
	}
	for _, mode := range []string{"disabled", "automatic"} {
		t.Run(mode, func(t *testing.T) { runCollectionMaintenanceLoad(t, mode) })
	}
}

func runCollectionMaintenanceLoad(t *testing.T, mode string) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	warehouse, db, store, admission, _ := queueFixture(t)
	t.Logf("mode=%s warehouse=%s", mode, warehouse)
	cols := make([]jsonprofile.Collection, 5)
	docs := make(map[string]map[string]string)
	for i := range cols {
		cols[i] = jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: fmt.Sprintf("load-%d", i)}
		if err := store.EnsureCollection(ctx, cols[i]); err != nil {
			t.Fatal(err)
		}
		docs[cols[i].CollectionID] = map[string]string{}
		for row := 0; row < 8; row++ {
			id, raw := fmt.Sprintf("r%d", row), fmt.Sprintf(" {\"value\":%d,\"marker\":0,\"members\":[{\"id\":\"a\"},{\"id\":\"b\"}]} ", row)
			docs[cols[i].CollectionID][id] = raw
			publishQueue(t, admission, newQueueWrite(t, admission, cols[i], id, raw))
		}
	}
	bootstrap, stopBootstrap := startCollectionReplicaWithOptions(t, warehouse, "all", replicaOptions{tenant: cols[0].TenantID, guardDirectory: privateReplicaGuard(t), guardDomain: "load_bootstrap"})
	fields := map[string]string{}
	for _, c := range cols {
		g := bootstrap.ready(replicaToken, c.CollectionID, nil)
		for _, f := range bootstrap.fields(replicaToken, c.CollectionID, g) {
			if f.Path == `$["value"]` {
				fields[c.CollectionID] = f.ID
			}
		}
		if fields[c.CollectionID] == "" {
			t.Fatal("missing inferred sum field", c.CollectionID)
		}
	}
	stopBootstrap()
	// Meter application and compactor traffic together. Catalog-originated S3
	// requests and other service CPU are outside these counters, explicitly.
	meter := &publicationMeter{objects: map[string]publicationObjectCost{}}
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		path := r.URL.Path
		meter.add(path, 1, 0, 0)
		if r.Body != nil {
			r.Body = &publicationBody{r.Body, func(n int) { meter.add(path, 0, 0, int64(n)) }}
		}
	}
	proxy.ModifyResponse = func(r *http.Response) error {
		path := r.Request.URL.Path
		r.Body = &publicationBody{r.Body, func(n int) { meter.add(path, 0, int64(n), 0) }}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	// Start an API-only reader before measurement; worker startup is counted so
	// the automatic arm cannot hide its initial quiet-collection work in warmup.
	reader, stopReader := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{tenant: cols[0].TenantID, s3Endpoint: server.URL, guardDirectory: privateReplicaGuard(t), guardDomain: "load_reader"})
	reader.db, reader.warehouse = db, warehouse
	beforeIO, beforeCPU := meter.snapshot(), capacityCPU()
	beforeEvents := capacityFile("memory.events")
	start := time.Now()
	_, stopWorker := startCollectionReplicaWithOptions(t, warehouse, "all", replicaOptions{tenant: cols[0].TenantID, maintenanceWorker: mode, s3Endpoint: server.URL, guardDirectory: privateReplicaGuard(t), guardDomain: "load_worker"})
	// The schedule starts with worker startup, not after it has finished upkeep.
	var wg sync.WaitGroup
	writeDone, readDone := make(chan struct{}), make(chan struct{})
	var admissions []acceptanceMutation
	var queryMS []int64
	var admissionMS []int64
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(writeDone)
		for i := 0; i < 60; i++ {
			if workloadWait(ctx, start.Add(time.Duration(i)*time.Second)) != nil {
				return
			}
			began := time.Now()
			row := i % 7 // r7 stays unchanged for an independent raw-byte check.
			raw := fmt.Sprintf(" {\"value\":%d,\"marker\":%d,\"members\":[{\"id\":\"a\"},{\"id\":\"b\"}]} ", row, i+1)
			m := reader.write(replicaToken, cols[0].CollectionID, fmt.Sprintf("r%d", row), raw, false)
			admissions = append(admissions, m)
			admissionMS = append(admissionMS, time.Since(began).Milliseconds())
		}
	}()
	go func() {
		defer wg.Done()
		defer close(readDone)
		for i := 0; i < 30; i++ {
			if workloadWait(ctx, start.Add(time.Duration(i*2)*time.Second)) != nil {
				return
			}
			began := time.Now()
			col := cols[i%len(cols)].CollectionID
			for retry := 0; retry < 2; retry++ {
				b := reader.expect(replicaToken, col, "POST", "/schema", map[string]any{}, "", 200)
				var g collectionapi.Schema
				if json.Unmarshal(b, &g) != nil || g.Generation < 1 {
					t.Error("published header unavailable", string(b))
					return
				}
				plan := queryspec.Plan{Collection: col, Output: "left", Mode: "count"}
				if i%2 == 1 {
					plan.Mode, plan.SumField = "sum", fields[col]
				}
				q := collectionapi.Query{Generation: g.Generation, Plan: plan, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
				code, b := reader.call(replicaToken, col, "POST", "/queries/execute", q, "")
				if code == 409 && retry == 0 {
					continue
				}
				var result collectionapi.Result
				if code != 200 || json.Unmarshal(b, &result) != nil || !result.Complete || (plan.Mode == "count" && result.Count != 8) || (plan.Mode == "sum" && (result.Sum == nil || *result.Sum != "28")) {
					t.Error("inexact/unavailable loaded query", i, code, string(b))
					return
				}
				break
			}
			elapsed := time.Since(began).Milliseconds()
			queryMS = append(queryMS, elapsed)
			t.Logf("LOAD_QUERY mode=%s index=%d elapsed_ms=%d", mode, i, elapsed)
		}
	}()
	// Joining clients on every exit prevents fixture teardown under in-flight I/O.
	defer func() { cancel(); wg.Wait() }()
	ages := map[string]*ingestQueueAge{}
	quietMS := map[string]int64{}
	completed := map[string]bool{}
	var peak, final ingestBacklog
	var drained time.Duration
	var failures []string
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for time.Since(start) < 75*time.Second && ctx.Err() == nil {
		<-ticker.C
		b, err := sampleIngest(ctx, reader, ages)
		if err != nil {
			t.Fatal(err)
		}
		final = b
		peak.Pending = max(peak.Pending, b.Pending)
		peak.PublicationAgeMS = max(peak.PublicationAgeMS, b.PublicationAgeMS)
		peak.SchemaPending = max(peak.SchemaPending, b.SchemaPending)
		peak.SchemaAgeMS = max(peak.SchemaAgeMS, b.SchemaAgeMS)
		for i, c := range cols {
			j, err := admission.Maintenance(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "disabled" && j.Generation != 0 {
				t.Fatal("disabled arm enqueued maintenance")
			}
			if j.Complete && j.Spec.Kind == "data" && !j.Result.Noop {
				completed[fmt.Sprintf("%s/%d", c.CollectionID, j.Generation)] = true
				if i > 0 && quietMS[c.CollectionID] == 0 {
					quietMS[c.CollectionID] = time.Since(start).Milliseconds()
				}
			}
		}
		select {
		case <-writeDone:
			select {
			case <-readDone:
				if b.Pending == 0 && b.SchemaPending == 0 {
					drained = time.Since(start)
				}
			default:
			}
		default:
		}
		if drained != 0 {
			break
		}
	}
	// End measured traffic before final all-record audit and normal shutdown.
	afterCPU, ioCost := capacityCPU(), publicationCost(beforeIO, meter.snapshot())
	afterEvents := capacityFile("memory.events")
	cancel()
	wg.Wait()
	for _, m := range admissions {
		docs[m.col][m.id] = m.raw
	}
	if len(admissions) != 60 || len(queryMS) != 30 || drained == 0 || peak.Pending > 15 || peak.PublicationAgeMS > 15000 || peak.SchemaAgeMS > 15000 {
		failures = append(failures, "write/read/backlog/drain gate failed")
	}
	for _, ms := range queryMS {
		if ms > 15000 {
			failures = append(failures, "query exceeded 15s")
		}
	}
	if mode == "automatic" {
		if len(quietMS) != 4 {
			failures = append(failures, "quiet collection starved")
		}
		for _, ms := range quietMS {
			if ms > 30000 {
				failures = append(failures, "quiet rewrite exceeded 30s")
			}
		}
	}
	if beforeEvents != afterEvents {
		failures = append(failures, "cgroup memory events changed")
	}
	sort.Slice(queryMS, func(i, j int) bool { return queryMS[i] < queryMS[j] })
	metrics := map[string]any{"mode": mode, "warehouse": warehouse, "admissions": len(admissions), "query_ms_sorted": queryMS, "admission_ms": admissionMS, "quiet_rewrite_ms": quietMS, "observed_useful_rewrites": len(completed), "peak_backlog": peak, "final_backlog": final, "drained_at_ms": drained.Milliseconds(), "cpu_usage_usec": afterCPU["usage_usec"] - beforeCPU["usage_usec"], "cpu_throttled_usec": afterCPU["throttled_usec"] - beforeCPU["throttled_usec"], "io": ioCost, "memory_events_before": beforeEvents, "memory_events_after": afterEvents, "failures": failures}
	wire, _ := json.Marshal(metrics)
	t.Logf("MAINTENANCE_LOAD %s", wire)
	auditCtx, auditCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer auditCancel()
	for _, m := range admissions {
		r, err := admission.Receipt(auditCtx, jsonprofile.RecordKey{Collection: cols[0], RecordID: m.id}, m.op)
		if err != nil || !r.Complete || r.Revision != m.revision {
			t.Error("admitted operation not published", m.id, r, err)
		}
	}
	for col, records := range docs {
		for id, want := range records {
			if got := reader.expect(replicaToken, col, "GET", "/records/"+id, nil, "", 200); string(got) != want {
				t.Error("final original-byte mismatch", col, id)
			}
		}
	}
	stopWorker()
	stopReader()
	if len(failures) != 0 {
		t.Fatal(failures)
	}
}
