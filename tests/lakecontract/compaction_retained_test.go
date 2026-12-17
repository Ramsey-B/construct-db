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
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Opt-in retained-data repair, never fixture recreation. Supply one original
// unpartitioned + bucketed pair from the pruning report per unchanged run.
func TestLakeCompactionRetained(t *testing.T) {
	warehouses := strings.Split(os.Getenv("LAKE_COMPACTION_RETAINED"), ",")
	if os.Getenv("LAKE_INTEGRATION") != "1" || len(warehouses) != 2 {
		t.Skip("explicit retained pruning pair required")
	}
	for _, warehouse := range warehouses {
		t.Run(warehouse, func(t *testing.T) {
			ctx := context.Background()
			before := batchState(t, warehouse)
			want := compactRows(t, warehouse, before)
			if len(want) != 2560 {
				t.Fatalf("expected retained 2560-record fixture, got %d", len(want))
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
			server := httptest.NewServer(proxy)
			defer server.Close()
			s, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(server.URL, "http://")), "lake", "generic")
			if err != nil {
				t.Fatal(err)
			}
			c := jsonprofile.Collection{TenantID: "pruning-tenant", CollectionID: "random-records"}
			key := jsonprofile.RecordKey{Collection: c, RecordID: workloadID(c.TenantID, c.CollectionID, 0)}
			measure := func(label string) publicationReadCost {
				start := meter.snapshot()
				head, e := s.Head(ctx, key)
				if e != nil || string(head.Raw) != workloadRaw(0, 2688) || head.Revision != 5 {
					t.Fatalf("head oracle %s: revision=%d %v", label, head.Revision, e)
				}
				cost := publicationCost(start, meter.snapshot())
				b, _ := json.Marshal(cost)
				t.Logf("compaction_head warehouse=%s stage=%s cost=%s", warehouse, label, b)
				return cost
			}
			old := measure("before")
			var initialFiles, finalFiles int
			for i := 0; i < 20; i++ {
				r := compactRun(t, warehouse, before.table, fmt.Sprintf("retained-repair-%02d", i))
				if r.Replayed {
					t.Fatal("fixture already measured; do not reuse as a fresh baseline")
				}
				if i == 0 {
					initialFiles = r.PlannedDataFiles
				}
				finalFiles = r.PlannedDataFiles - r.RemovedDataFiles + r.AddedDataFiles
				if r.Noop {
					break
				}
				if i == 19 {
					t.Fatal("bounded repair did not converge within 20 jobs")
				}
			}
			after := batchState(t, warehouse)
			assertCompactRows(t, warehouse, after, want)
			assertCompactRows(t, warehouse, before, want)
			current := measure("after")
			if finalFiles >= initialFiles || current.Download*2 > old.Download {
				t.Fatalf("repair gate initial_files=%d final_files=%d before=%+v after=%+v", initialFiles, finalFiles, old, current)
			}
			t.Logf("compaction_repair warehouse=%s files=%d->%d snapshots=%d->%d exact_rows=%d", warehouse, initialFiles, finalFiles, before.snapshot, after.snapshot, len(want))
		})
	}
}
