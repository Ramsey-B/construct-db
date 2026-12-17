package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// One explicitly selected, read-only diagnostic; never repairs or drains a fixture.
func TestLakeQueryLifecycle(t *testing.T) {
	warehouse := os.Getenv("LAKE_QUERY_LIFECYCLE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse != "preflight_1791649318042227779" {
		t.Skip("frozen retained traffic diagnostic only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := queueControl(t)
	var complete, pending int
	if e := db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE complete),count(*) FILTER(WHERE NOT complete) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&complete, &pending); e != nil || complete != 828 || pending != 0 {
		t.Fatal("fixture changed", complete, pending, e)
	}
	s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	j, e := a.Maintenance(ctx, c)
	if e != nil || !j.Complete || j.Generation != 12 {
		t.Fatal("maintenance not complete", j, e)
	}
	var ids [][]string
	if e = json.Unmarshal(scopedIDsJSON, &ids); e != nil {
		t.Fatal(e)
	}
	state := &workloadState{history: map[jsonprofile.RecordKey]map[int64]workloadVersion{}, minimum: map[jsonprofile.RecordKey]int64{}}
	for bucket, names := range ids {
		for i, id := range names {
			key := jsonprofile.RecordKey{Collection: c, RecordID: id}
			v := workloadVersion{raw: workloadRaw(i, 0)}
			rev := int64(1)
			if bucket == 0 && i%16 == 0 {
				rev = 2
				v.raw = workloadRaw(i, 1)
				if i == 0 {
					v = workloadVersion{deleted: true}
				}
			}
			state.history[key] = map[int64]workloadVersion{rev: v}
			state.minimum[key] = rev
		}
	}
	for i := 0; i < 600; i++ {
		key := jsonprofile.RecordKey{Collection: c, RecordID: ids[0][i%64]}
		rev := state.minimum[key] + 1
		v := workloadVersion{raw: workloadRaw(i%64, i+2)}
		if (i/64)%4 == 2 {
			v = workloadVersion{deleted: true}
		}
		state.history[key] = map[int64]workloadVersion{rev: v}
		state.minimum[key] = rev
	}
	reuse := os.Getenv("LAKE_QUERY_REUSE") == "1"
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ReuseEngine: reuse})
	defer reader.Close()
	var oracle *sql.DB
	if reuse {
		oracle, e = recordOpener(warehouse)(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer oracle.Close()
	}
	var events []lakerecords.QueryEngineEvent
	ctx = lakerecords.WithQueryEngineObserver(ctx, func(event lakerecords.QueryEngineEvent) { events = append(events, event) })
	var resourceMu sync.Mutex
	var resources []map[string]any
	sample := func() {
		fds, _ := os.ReadDir("/proc/self/fd")
		tasks, _ := os.ReadDir("/proc/self/task")
		sockets, _ := os.ReadFile("/proc/net/sockstat")
		resourceMu.Lock()
		resources = append(resources, map[string]any{"fds": len(fds), "threads": len(tasks), "sockets": string(sockets)})
		resourceMu.Unlock()
	}
	sample()
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				sample()
			}
		}
	}()
	defer func() { close(done); <-stopped }()

	began := time.Now()
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	captureMS := float64(time.Since(began)) / float64(time.Millisecond)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: workloadCatalog(c.TenantID).Collections["devices"]}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
	initial := cut.Snapshots()[0]
	fingerprint := compactRows(t, warehouse, batchTableState{path: initial.MetadataLocation, snapshot: initial.SnapshotID})
	var measurements []map[string]any
	for i := 0; i < 12; i++ {
		p, _ := workloadPlan(i % 6)
		if p.Relation != "" {
			p.Relation = "self"
		} else {
			p.Collection = c.CollectionID
		}
		began = time.Now()
		got, err := reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
		executeMS := float64(time.Since(began)) / float64(time.Millisecond)
		if err != nil {
			t.Fatalf("retained shape %d: %v", i, err)
		}
		minimum := map[jsonprofile.RecordKey]int64{}
		for k, v := range state.minimum {
			minimum[k] = v
		}
		began = time.Now()
		var raw map[string]map[string]string
		if reuse {
			raw, err = trafficOracleDB(ctx, oracle, c, cut, state, minimum)
		} else {
			raw, err = trafficOracle(ctx, warehouse, c, cut, state, minimum)
		}
		oracleMS := float64(time.Since(began)) / float64(time.Millisecond)
		if err != nil {
			t.Fatalf("retained oracle %d: %v", i, err)
		}
		if !trafficAnswerMatches(got, queryOracle(t, raw, cat, p)) {
			t.Fatalf("wrong retained shape %d", i)
		}
		measurements = append(measurements, map[string]any{"shape": i, "execute_ms": executeMS, "oracle_ms": oracleMS})
	}

	after, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil || !reflect.DeepEqual(cut.Snapshots(), after.Snapshots()) {
		t.Fatal("retained head changed", err)
	}
	assertCompactRows(t, warehouse, batchTableState{path: initial.MetadataLocation, snapshot: initial.SnapshotID}, fingerprint)
	reader.Close()
	if oracle != nil {
		oracle.Close()
	}
	sample()
	resourceMu.Lock()
	report := map[string]any{"warehouse": warehouse, "reuse": reuse, "snapshot": fmt.Sprint(initial.SnapshotID), "capture_ms": captureMS, "shapes": measurements, "engine_events": events, "resources": append([]map[string]any(nil), resources...), "writes": 0, "retries": 0, "head_unchanged": true}
	resourceMu.Unlock()
	wire, _ := json.Marshal(report)
	t.Logf("QUERY_LIFECYCLE %s", wire)
}
