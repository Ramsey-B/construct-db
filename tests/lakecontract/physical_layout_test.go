package lakecontract

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakePhysicalLayout(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LAYOUT_TEST_BINARY") == "" {
		t.Skip("explicit physical-layout qualification")
	}
	ctx := context.Background()
	warehouse := os.Getenv("LAKE_LAYOUT_RESUME")
	resumed := warehouse != ""
	var control *sql.DB
	var store *lakerecords.Store
	var col jsonprofile.Collection
	if !resumed {
		warehouse, control, store, _, col = queueFixture(t)
	} else {
		control = queueControl(t)
		var err error
		store, err = lakerecords.New(recordOpener(warehouse), "lake", "generic")
		if err != nil {
			t.Fatal(err)
		}
		col = jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}
	}
	for start := 0; !resumed && start < 2048; start += 64 {
		batch := make([]lakerecords.Mutation, 64)
		for j := range batch {
			i := start + j
			batch[j] = lakerecords.Mutation{Key: jsonprofile.RecordKey{Collection: col, RecordID: fmt.Sprintf("r%06d", i)}, OperationID: "layout-fixture", Raw: []byte(coldArrayRaw(i))}
		}
		if got, err := store.ApplyBatch(ctx, batch); err != nil || len(got) != len(batch) {
			t.Fatal("bounded publication", err)
		}
	}
	before := batchState(t, warehouse)
	if !resumed && before.totalAddedFiles != 32 {
		t.Fatalf("publisher layout %+v", before)
	}
	if resumed {
		parent, err := strconv.ParseInt(os.Getenv("LAKE_LAYOUT_PARENT_SNAPSHOT"), 10, 64)
		if err != nil || parent <= 0 || parent == before.snapshot {
			t.Fatal("explicit prior snapshot required")
		}
		before.snapshot = parent
	}
	original := compactRows(t, warehouse, before)
	// Meter actual query bucket responses, not logical row sizes or OS cache.
	var all, parquet atomic.Int64
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method == http.MethodGet {
			var column *atomic.Int64
			if strings.HasSuffix(resp.Request.URL.Path, ".parquet") {
				column = &parquet
			}
			resp.Body = &meteredBucketBody{resp.Body, &all, column}
		}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	readStore, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(server.URL, "http://")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	admission, err := lakerecords.NewAdmission(control, readStore, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: col.TenantID, Collections: map[string]lakerecords.QueryCollection{col.CollectionID: {
		ValidateTypes: true, Fields: map[string]lakerecords.QueryField{
			"key":      {Path: []string{"recordKey"}, Type: "string"},
			"country":  {Path: []string{"country"}, Type: "string"},
			"sponsor":  {Path: []string{"sponsor"}, Type: "string"},
			"artifact": {Path: []string{"artifact"}, Type: "string"},
			"cost":     {Path: []string{"cost"}, Type: "integer"},
			"kind":     {Array: []string{"checks"}, Path: []string{"kind"}, Type: "string"},
			"active":   {Array: []string{"checks"}, Path: []string{"active"}, Type: "boolean"},
		},
	}}}
	plan := func(mode string) lakerecords.QueryPlan {
		p := lakerecords.QueryPlan{Collection: col.CollectionID, Output: "left", Mode: mode, Predicates: []lakerecords.QueryPredicate{
			lakeEq("left", "country", `"US"`), lakeEq("left", "sponsor", `"patron"`), lakeEq("left", "artifact", `"painting"`),
			lakeEq("left", "kind", `"approved"`), lakeEq("left", "active", `true`),
		}}
		if mode == "sum" {
			p.SumField = "cost"
		}
		if mode == "records" {
			p.Predicates = append(p.Predicates, lakeEq("left", "key", `"r000000"`))
		}
		return p
	}
	run := func(p lakerecords.QueryPlan) (lakerecords.QueryResult, error) {
		reader := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		defer reader.Close()
		cut, err := reader.Capture(ctx, col.TenantID, []string{col.CollectionID}, nil)
		if err != nil {
			return lakerecords.QueryResult{}, err
		}
		return reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
	}
	check := func(phase string) {
		t.Helper()
		for _, mode := range []string{"count", "sum", "records"} {
			all.Store(0)
			parquet.Store(0)
			start := time.Now()
			got, err := run(plan(mode))
			elapsed := time.Since(start)
			want := volumeWant(2048, mode)
			if err != nil || !got.Complete || got.Count != want.Count {
				t.Fatalf("%s/%s count=%d complete=%v err=%v", phase, mode, got.Count, got.Complete, err)
			}
			if mode == "sum" && (got.Sum == nil || *got.Sum != *want.Sum) {
				t.Fatal("inexact sum")
			}
			if mode == "records" && (len(got.Records) != 1 || got.Records[0].ID != "r000000" || got.Records[0].Raw != coldArrayRaw(0)) {
				t.Fatal("original bytes changed")
			}
			t.Logf("phase=%s mode=%s exact=true count=%d elapsed_ms=%d bucket_bytes=%d parquet_bytes=%d", phase, mode, got.Count, elapsed.Milliseconds(), all.Load(), parquet.Load())
		}
	}
	if !resumed {
		check("bounded_publication")
	}
	command := exec.CommandContext(ctx, os.Getenv("LAKE_LAYOUT_TEST_BINARY"), "-test.run", "^TestLayoutBucketRewrite$", "-test.v", "-test.count=1", "-test.timeout=100s")
	command.Env = append(os.Environ(), "LAKE_LAYOUT_WAREHOUSE="+warehouse, "LAKE_LAYOUT_TABLE="+strings.TrimPrefix(before.table, "lake.generic."))
	if resumed {
		command.Env = append(command.Env, "LAKE_LAYOUT_VERIFY=1")
	}
	output, err := command.CombinedOutput()
	t.Logf("production writer qualification: %s", output)
	if err != nil {
		t.Fatal("layout rewrite", err)
	}
	after := batchState(t, warehouse)
	if after.addedFiles != 1 || after.snapshot == before.snapshot {
		t.Fatal("missing consolidated snapshot")
	}
	assertCompactRows(t, warehouse, after, original)
	// Old snapshot still has the exact data; nothing was vacuumed or overwritten.
	assertCompactRows(t, warehouse, before, original)
	check("consolidated")
	// This new record cannot match. Its incompatible referenced value must still
	// reject the whole query instead of silently returning the previous count.
	_, err = store.Apply(ctx, lakerecords.Mutation{Key: jsonprofile.RecordKey{Collection: col, RecordID: "off-filter"}, OperationID: "negative", Raw: []byte(`{"country":"CA","checks":[{"kind":17,"active":false}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run(plan("count")); !errors.Is(err, lakerecords.ErrQuerySchemaChanged) || got.Complete {
		t.Fatalf("bad off-filter record accepted: %v %v", got.Complete, err)
	}
	t.Logf("off_filter_drift=rejected all_original_row_fingerprints=2048 retained_warehouse=%s", warehouse)
	if b, e := os.ReadFile("/proc/self/status"); e == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				t.Logf("parent_process_peak resumed=%v includes_seed=%v excludes_child=true %s", resumed, !resumed, line)
			}
		}
	}
}
