package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

// Frozen small lifecycle/I/O gate, not the retained 2GiB capacity experiment.
func TestLakeSubtreeProjections(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, control, _, oldAdmission, c := queueFixture(t)
	oldRaw := `{"n":7,"a":[{"x":"yes","active":true}]}`
	publishQueue(t, oldAdmission, newQueueWrite(t, oldAdmission, c, "old", oldRaw))
	oldReader := lakeQueryReader(t, oldAdmission, warehouse)
	oldCut, err := oldReader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meter := &publicationMeter{objects: map[string]publicationObjectCost{}}
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) { direct(r); meter.add(r.URL.Path, 1, 0, 0) }
	proxy.ModifyResponse = func(r *http.Response) error {
		path := r.Request.URL.Path
		r.Body = &publicationBody{r.Body, func(n int) { meter.add(path, 0, int64(n), 0) }}
		return nil
	}
	bucket := httptest.NewServer(proxy)
	defer bucket.Close()
	store, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(bucket.URL, "http://")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, store.WithSubtreeProjections(), warehouse)
	if err != nil {
		t.Fatal(err)
	}
	reader := lakeQueryReader(t, a, warehouse)
	raw := map[string]string{"old": oldRaw}
	var writes []lakerecords.Write
	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("r%05d", i)
		// Existing deterministic high-entropy payload generator; only payload is
		// borrowed. Membership/sums below are an independent index oracle.
		var wide map[string]json.RawMessage
		if err := json.Unmarshal([]byte(volumeRaw(i)), &wide); err != nil {
			t.Fatal(err)
		}
		members := `{"x":"yes","active":true,"payload":` + string(wide["padding"]) + `}`
		if i%2 == 1 {
			members = `{"x":"yes","active":false,"payload":` + string(wide["padding"]) + `},{"x":"no","active":true}`
		}
		if i%4 == 0 {
			members += `,{"x":"yes","active":true}`
		}
		raw[id] = ` {"n":9007199254740993,"a":[` + members + `]} `
		writes = append(writes, newQueueWrite(t, a, c, id, raw[id]))
	}
	publishQueue(t, a, writes...)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {ValidateTypes: true, Fields: map[string]lakerecords.QueryField{
		"n": {Path: []string{"n"}, Type: "integer"}, "x": {Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, "active": {Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
	}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "x", `"yes"`), lakeEq("left", "active", `true`)}}
	limits := lakerecords.QueryLimits{Rows: 100, Bytes: 8 << 20}
	capture := func() lakerecords.QueryCut {
		t.Helper()
		cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if e != nil {
			t.Fatal(e)
		}
		return cut
	}
	mixed := capture()
	if got, e := reader.Execute(ctx, mixed, cat, plan, limits); e != nil || got.Count != 33 || got.Strategy != "pinned_raw_json" {
		t.Fatal("mixed coverage", got, e)
	}
	if got, e := oldReader.Execute(ctx, oldCut, cat, plan, limits); e != nil || got.Count != 1 {
		t.Fatal("pre-extension cut", got, e)
	}
	// Reconstructed current-version writer with selection OFF still maintains
	// groups. This is an actual replacement, not a synthetic backfill operation.
	plain, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	raw["old"] = oldRaw + "\n"
	publishQueue(t, plain, newQueueWrite(t, plain, c, "old", raw["old"]))
	covered := capture()
	for _, mode := range []string{"count", "sum", "records"} {
		p := plan
		p.Mode = mode
		if mode == "sum" {
			p.SumField = "n"
		}
		got, e := reader.Execute(ctx, covered, cat, p, limits)
		if e != nil || !got.Complete || got.Count != 33 || got.Strategy != "pinned_compact_subtree" {
			t.Fatal(mode, got, e)
		}
		if mode == "sum" && (got.Sum == nil || *got.Sum != "288230376151711783") {
			t.Fatal("parent sum", got.Sum)
		}
		if mode == "records" {
			for _, r := range got.Records {
				if r.Raw != raw[r.ID] {
					t.Fatal("original bytes changed", r.ID)
				}
			}
		}
	}
	// Independent fresh engines, same retained cut, once each. Require actual
	// Parquet response-byte reduction, not an EXPLAIN or footer-size estimate.
	var costs []int64
	for _, baseline := range []bool{true, false} {
		r, e := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{RawBaseline: baseline})
		if e != nil {
			t.Fatal(e)
		}
		cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if e != nil {
			t.Fatal(e)
		}
		before := meter.snapshot()
		start := time.Now()
		got, e := r.Execute(ctx, cut, cat, plan, limits)
		cost := publicationCost(before, meter.snapshot())
		r.Close()
		if e != nil || got.Count != 33 {
			t.Fatal(got, e)
		}
		wire, _ := json.Marshal(cost)
		t.Logf("subtree_cold baseline=%t elapsed_ms=%d io=%s", baseline, time.Since(start).Milliseconds(), wire)
		// Read the public metric wire rather than couple to internal test fields.
		var metric struct {
			Parquet int64 `json:"parquet_download_bytes"`
		}
		if json.Unmarshal(wire, &metric) != nil {
			t.Fatal("metric")
		}
		costs = append(costs, metric.Parquet)
	}
	if costs[0] <= 0 || costs[1] <= 0 || costs[1]*4 >= costs[0] {
		t.Fatal("insufficient bucket-byte reduction", costs)
	}
	before := batchState(t, warehouse)
	if receipts := publishQueue(t, plain, newQueueWrite(t, plain, c, "r00001", raw["r00001"])); !receipts[0].Unchanged || batchState(t, warehouse).snapshot != before.snapshot {
		t.Fatal("no-op rewrote projections")
	}
	publishQueue(t, plain, newQueueWrite(t, plain, c, "r00000", `{"n":1,"a":[{"x":"no","active":true}]}`))
	del := newQueueWrite(t, plain, c, "r00002", "")
	del.Delete = true
	publishQueue(t, plain, del)
	if got, e := reader.Execute(ctx, capture(), cat, plan, limits); e != nil || got.Count != 31 || got.Strategy != "pinned_compact_subtree" {
		t.Fatal("replace/delete", got, e)
	}
	if got, e := reader.Execute(ctx, covered, cat, plan, limits); e != nil || got.Count != 33 {
		t.Fatal("held cut changed", got, e)
	}
	state := batchState(t, warehouse)
	db, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	// This controlled corruption is confined to the new disposable warehouse.
	_, e = db.ExecContext(ctx, "UPDATE "+state.table+" SET p_0001='{}' WHERE record_id='r00001'")
	db.Close()
	if e != nil {
		t.Fatal(e)
	}
	if got, e := reader.Execute(ctx, capture(), cat, plan, limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatal("off-filter proof corruption", got, e)
	}
	t.Logf("subtree_lifecycle_pass warehouse=%s original_rows=65 replacement_delete=true held_cut=true mixed_raw_fallback=true", warehouse)
}
