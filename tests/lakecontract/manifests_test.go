package lakecontract

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Independent reader checks live data AND delete files. The maintenance process
// additionally verifies effective file/data sequences and all v2 file statistics.
func manifestLiveFiles(t *testing.T, warehouse string, state batchTableState) map[string]string {
	t.Helper()
	db, err := recordOpener(warehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT file_path, content || ':' || record_count::VARCHAR FROM iceberg_metadata(?) WHERE status != 'DELETED'`, state.path)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var path, value string
		if err = rows.Scan(&path, &value); err != nil {
			t.Fatal(err)
		}
		if _, ok := out[path]; ok {
			t.Fatal("duplicate live file")
		}
		out[path] = value
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func manifestReadPasses(before, after publicationReadCost, bucketed bool) bool {
	if before.Download <= 0 || after.Download <= 0 || after.Requests > before.Requests || after.Download > before.Download || after.ParquetBytes > before.ParquetBytes {
		return false
	}
	oldMetadata, newMetadata := before.Download-before.ParquetBytes, after.Download-after.ParquetBytes
	return oldMetadata > 0 && newMetadata >= 0 && (!bucketed || newMetadata*2 <= oldMetadata)
}

func TestManifestReadGate(t *testing.T) {
	p := publicationReadCost{Requests: 10, Download: 120, ParquetBytes: 20}
	for _, tc := range []struct {
		after          publicationReadCost
		bucketed, want bool
	}{
		{publicationReadCost{Requests: 8, Download: 70, ParquetBytes: 20}, true, true},
		{publicationReadCost{Requests: 8, Download: 71, ParquetBytes: 20}, true, false},
		{publicationReadCost{Requests: 8, Download: 71, ParquetBytes: 20}, false, true},
		{publicationReadCost{Requests: 11, Download: 70, ParquetBytes: 20}, true, false},
		{publicationReadCost{Requests: 8, Download: 70, ParquetBytes: 21}, true, false},
		{publicationReadCost{}, true, false},
	} {
		if manifestReadPasses(p, tc.after, tc.bucketed) != tc.want {
			t.Fatal(tc)
		}
	}
}

// Same physical rows/files before and after: measure a Head and a whole cold
// no-op Step (durable receipt/revision bookkeeping, but no data publication).
// Changed-write MERGE performance is deliberately not inferred from this test.
func TestLakeManifestRetained(t *testing.T) {
	warehouses := strings.Split(os.Getenv("LAKE_MANIFEST_RETAINED"), ",")
	if os.Getenv("LAKE_INTEGRATION") != "1" || len(warehouses) != 2 {
		t.Skip("explicit retained compacted unpartitioned,bucketed pair required")
	}
	for index, warehouse := range warehouses {
		t.Run(warehouse, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			before := batchState(t, warehouse)
			want := compactRows(t, warehouse, before)
			if len(want) != 2560 {
				t.Fatal("expected retained 2560 records")
			}
			files := manifestLiveFiles(t, warehouse, before)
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
			server := httptest.NewServer(proxy)
			defer server.Close()
			s, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(server.URL, "http://")), "lake", "generic")
			if err != nil {
				t.Fatal(err)
			}
			a, err := lakerecords.NewAdmission(queueControl(t), s, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			c := jsonprofile.Collection{TenantID: "pruning-tenant", CollectionID: "random-records"}
			key := jsonprofile.RecordKey{Collection: c, RecordID: workloadID(c.TenantID, c.CollectionID, 0)}
			measure := func(stage string) map[string]publicationReadCost {
				costs := map[string]publicationReadCost{}
				start := meter.snapshot()
				began := time.Now()
				head, e := s.Head(ctx, key)
				if e != nil || head.Revision != 5 || string(head.Raw) != workloadRaw(0, 2688) {
					t.Fatalf("head evidence: %+v %v", head.Key, e)
				}
				costs["head"] = publicationCost(start, meter.snapshot())
				wire, _ := json.Marshal(map[string]any{"warehouse": warehouse, "stage": stage, "kind": "head", "cost": costs["head"], "ms": float64(time.Since(began)) / float64(time.Millisecond)})
				t.Logf("manifest_read %s", wire)
				w := newQueueWrite(t, a, c, key.RecordID, string(head.Raw))
				if _, e = a.Submit(ctx, []lakerecords.Write{w}); e != nil {
					t.Fatal(e)
				}
				start = meter.snapshot()
				began = time.Now()
				if ok, e := a.Step(ctx); !ok || e != nil {
					t.Fatalf("no-op Step: %v %v", ok, e)
				}
				costs["noop_step"] = publicationCost(start, meter.snapshot())
				wire, _ = json.Marshal(map[string]any{"warehouse": warehouse, "stage": stage, "kind": "noop_step", "cost": costs["noop_step"], "ms": float64(time.Since(began)) / float64(time.Millisecond)})
				t.Logf("manifest_read %s", wire)
				receipt, e := a.Receipt(ctx, w.Key, w.OperationID)
				if e != nil || !receipt.Complete || !receipt.Unchanged || receipt.PayloadRevision != 5 {
					t.Fatalf("no-op receipt: %+v %v", receipt, e)
				}
				return costs
			}
			old := measure("before")
			if batchState(t, warehouse).snapshot != before.snapshot {
				t.Fatal("no-op changed snapshot")
			}
			r := compactRun(t, warehouse, before.table, "manifest-cost-v1", "-kind", "manifests")
			if r.Replayed || r.Noop || r.RemovedManifests <= r.AddedManifests || r.TotalIO.ReadBytes != r.TotalIO.MetadataBytes {
				t.Fatalf("not a fresh metadata-only rewrite: %+v", r)
			}
			after := batchState(t, warehouse)
			assertCompactRows(t, warehouse, after, want)
			assertCompactRows(t, warehouse, before, want)
			if !reflect.DeepEqual(files, manifestLiveFiles(t, warehouse, after)) {
				t.Fatal("changed live data/delete files")
			}
			current := measure("after")
			if batchState(t, warehouse).snapshot != after.snapshot {
				t.Fatal("no-op changed snapshot")
			}
			for _, kind := range []string{"head", "noop_step"} {
				if !manifestReadPasses(old[kind], current[kind], index == 1) {
					t.Errorf("manifest read gate kind=%s before=%+v after=%+v bucketed=%v", kind, old[kind], current[kind], index == 1)
				}
			}
		})
	}
}
