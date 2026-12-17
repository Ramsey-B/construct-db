package lakecontract

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"jsonstorage/internal/lakerecords"
)

type meteredBucketBody struct {
	io.ReadCloser
	all, parquet *atomic.Int64
}

func (b *meteredBucketBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.all.Add(int64(n))
	if b.parquet != nil {
		b.parquet.Add(int64(n))
	}
	return n, err
}

// Fixed hypothesis: exact scalar counts can avoid payload column downloads.
// 64 records, each with 64 KiB deterministic high-entropy padding; same snapshot,
// predicate and reader resources; fresh DuckDB per query. Zero wrong results and
// typed Parquet response bytes <=20% of raw baseline. This is column pruning,
// not throughput, row/partition pruning or a warmed-cache latency benchmark.
func TestLakeProjectionPruning(t *testing.T) {
	testLakeProjectionPruning(t, false)
}

func TestLakeProjectionPruningLaggingSchema(t *testing.T) {
	testLakeProjectionPruning(t, true)
}

func testLakeProjectionPruning(t *testing.T, validateTypes bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, control, s, _, c := queueFixture(t)
	s, err := s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(81273))
	var writes []lakerecords.Write
	for i := 0; i < 64; i++ {
		padding := make([]byte, 48<<10)
		if _, err = rng.Read(padding); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(map[string]any{"key": fmt.Sprintf("k%02d", i), "amount": i, "padding": base64.StdEncoding.EncodeToString(padding)})
		if err != nil {
			t.Fatal(err)
		}
		writes = append(writes, newQueueWrite(t, a, c, fmt.Sprintf("record-%02d", i), string(b)))
	}
	publishQueue(t, a, writes...)
	var all, parquet, gets atomic.Int64
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method == http.MethodGet {
			gets.Add(1)
			var counter *atomic.Int64
			if strings.HasSuffix(resp.Request.URL.Path, ".parquet") {
				counter = &parquet
				if os.Getenv("LAKE_PRUNING_DIAGNOSTIC") == "1" {
					t.Logf("parquet GET range=%s response_length=%d", resp.Request.Header.Get("Range"), resp.ContentLength)
				}
			}
			resp.Body = &meteredBucketBody{resp.Body, &all, counter}
		}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	endpoint := strings.TrimPrefix(server.URL, "http://")
	open := recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", endpoint)
	profilePath := filepath.Join(t.TempDir(), "query-profile.json")
	if os.Getenv("LAKE_PRUNING_DIAGNOSTIC") == "1" {
		underlying := open
		open = func(ctx context.Context) (*sql.DB, error) {
			db, err := underlying(ctx)
			if err != nil {
				return nil, err
			}
			rows, err := db.QueryContext(ctx, `SELECT name,value FROM duckdb_settings() WHERE name LIKE '%prefetch%' OR name LIKE '%parquet%'`)
			if err != nil {
				db.Close()
				return nil, err
			}
			for rows.Next() {
				var k, v string
				if err = rows.Scan(&k, &v); err != nil {
					rows.Close()
					db.Close()
					return nil, err
				}
				t.Logf("setting %s=%s", k, v)
			}
			rows.Close()
			if _, err = db.ExecContext(ctx, "SET enable_profiling='json'"); err != nil {
				db.Close()
				return nil, err
			}
			if _, err = db.ExecContext(ctx, "SET profiling_output='"+strings.ReplaceAll(profilePath, "'", "''")+"'"); err != nil {
				db.Close()
				return nil, err
			}
			return db, nil
		}
	}
	readStore, err := lakerecords.New(open, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	readAdmission, err := lakerecords.NewAdmission(control, readStore, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {ValidateTypes: validateTypes, Fields: map[string]lakerecords.QueryField{"key": {Path: []string{"key"}, Type: "string"}}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "key", `"k17"`)}}
	var sizes []int64
	var snapshot int64
	for _, raw := range []bool{false, true} {
		reader := lakeQueryReader(t, readAdmission, warehouse, lakerecords.QueryReaderOptions{RawBaseline: raw})
		cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if snapshot != 0 && snapshot != cut.Snapshots()[0].SnapshotID {
			t.Fatal("comparison snapshot changed")
		}
		snapshot = cut.Snapshots()[0].SnapshotID
		all.Store(0)
		parquet.Store(0)
		gets.Store(0)
		got, err := reader.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20})
		if os.Getenv("LAKE_PRUNING_DIAGNOSTIC") == "1" {
			b, e := os.ReadFile(profilePath)
			if e != nil {
				t.Fatal(e)
			}
			var node map[string]any
			if e = json.Unmarshal(b, &node); e != nil {
				t.Fatal(e)
			}
			var walk func(map[string]any)
			walk = func(n map[string]any) {
				if name, _ := n["operator_name"].(string); strings.Contains(name, "SCAN") {
					j, _ := json.Marshal(n["extra_info"])
					t.Logf("operator=%s cardinality=%v rows_scanned=%v extra=%s", name, n["operator_cardinality"], n["operator_rows_scanned"], j)
				}
				if children, ok := n["children"].([]any); ok {
					for _, child := range children {
						walk(child.(map[string]any))
					}
				}
			}
			walk(node)
		}
		strategy := "pinned_typed_scalar"
		if raw {
			strategy = "pinned_raw_json"
		}
		if err != nil || !got.Complete || got.Count != 1 || got.Strategy != strategy {
			t.Fatalf("pruning answer: %+v %v", got, err)
		}
		sizes = append(sizes, parquet.Load())
		t.Logf("raw_baseline=%v parquet_response_bytes=%d all_bucket_response_bytes=%d get_requests=%d snapshot=%d warehouse=%s", raw, parquet.Load(), all.Load(), gets.Load(), snapshot, warehouse)
	}
	if sizes[1] < 1<<20 || sizes[0]*5 > sizes[1] {
		t.Fatalf("column pruning gate failed: typed=%d raw=%d", sizes[0], sizes[1])
	}
}
