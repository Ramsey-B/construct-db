package lakecontract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Count actual HTTP bodies consumed, not Content-Length or requested ranges.
// Paths stay inside the test; reports contain counts, never credentials/payloads.
type publicationObjectCost struct {
	Requests, Download, Upload int64
}
type publicationMeter struct {
	mu      sync.Mutex
	objects map[string]publicationObjectCost
}
type publicationBody struct {
	io.ReadCloser
	add func(int)
}

func (b *publicationBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.add(n)
	return n, err
}
func (m *publicationMeter) add(path string, requests, download, upload int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.objects[path]
	v.Requests += requests
	v.Download += download
	v.Upload += upload
	m.objects[path] = v
}
func (m *publicationMeter) snapshot() map[string]publicationObjectCost {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]publicationObjectCost, len(m.objects))
	for k, v := range m.objects {
		out[k] = v
	}
	return out
}

type publicationReadCost struct {
	Requests        int64 `json:"requests"`
	Download        int64 `json:"download_bytes"`
	Upload          int64 `json:"upload_bytes"`
	ParquetBytes    int64 `json:"parquet_download_bytes"`
	ParquetObjects  int   `json:"parquet_read_objects"`
	ManifestObjects int   `json:"avro_read_objects"`
}

func publicationCost(before, after map[string]publicationObjectCost) publicationReadCost {
	var out publicationReadCost
	for path, now := range after {
		old := before[path]
		out.Requests += now.Requests - old.Requests
		out.Download += now.Download - old.Download
		out.Upload += now.Upload - old.Upload
		if now.Download > old.Download {
			if strings.HasSuffix(path, ".parquet") {
				out.ParquetObjects++
				out.ParquetBytes += now.Download - old.Download
			}
			if strings.HasSuffix(path, ".avro") {
				out.ManifestObjects++
			}
		}
	}
	return out
}

func publicationPruningPasses(plain, bucket publicationReadCost) bool {
	// A phase served entirely from the transaction's preceding head-read cache
	// must stay at zero; it does not establish an additional pruning benefit.
	return bucket.ParquetObjects*2 <= plain.ParquetObjects &&
		bucket.ParquetBytes*2 <= plain.ParquetBytes && bucket.Download <= plain.Download
}

func TestPublicationPruningGate(t *testing.T) {
	p := publicationReadCost{ParquetObjects: 4, ParquetBytes: 100, Download: 120}
	for _, tc := range []struct {
		name          string
		plain, bucket publicationReadCost
		want          bool
	}{
		{"half", p, publicationReadCost{ParquetObjects: 2, ParquetBytes: 50, Download: 100}, true},
		{"too-many-files", p, publicationReadCost{ParquetObjects: 3, ParquetBytes: 20, Download: 100}, false},
		{"too-many-parquet-bytes", p, publicationReadCost{ParquetObjects: 1, ParquetBytes: 51, Download: 100}, false},
		{"metadata-amplification", p, publicationReadCost{ParquetObjects: 1, ParquetBytes: 20, Download: 121}, false},
		{"cached-both", publicationReadCost{}, publicationReadCost{}, true},
		{"new-read-after-cached", publicationReadCost{}, publicationReadCost{Download: 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := publicationPruningPasses(tc.plain, tc.bucket); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

// A finite layout comparison, not a concurrent load test. Every mode gets the
// same IDs, payloads, seed order, probes and cold Step engines. The meter includes
// engine S3 traffic, not catalog-originated traffic or HTTP headers. Parquet counts
// include positional-delete files; Avro counts include manifest lists.
func TestLakePublicationPruning(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_PUBLICATION_PRUNING") != "1" {
		t.Skip("explicit finite partition qualification only")
	}
	runPublicationPruning(t, false, false)
}

func TestLakeCompactedPublication(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COMPACTED_PUBLICATION") != "1" {
		t.Skip("explicit compacted 1x/10x qualification only")
	}
	runPublicationPruning(t, true, false)
}

func TestLakeMaintainedPublication(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MAINTAINED_PUBLICATION") != "1" {
		t.Skip("explicit combined data/manifest 1x/10x qualification only")
	}
	runPublicationPruning(t, true, true)
}

func runPublicationPruning(t *testing.T, compacted, manifests bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	results := map[string]map[string]publicationReadCost{}
	totals := map[string]publicationReadCost{}
	durations := map[string]time.Duration{}
	for _, buckets := range []int{0, 16} {
		t.Run(fmt.Sprintf("buckets-%d", buckets), func(t *testing.T) {
			warehouse := bootstrapLake(t)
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
			open := recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(server.URL, "http://"))
			s, err := lakerecords.New(open, "lake", "generic")
			if err != nil {
				t.Fatal(err)
			}
			s, err = s.WithScalarProjections(16)
			if err != nil {
				t.Fatal(err)
			}
			c := jsonprofile.Collection{TenantID: "pruning-tenant", CollectionID: "random-records"}
			if buckets != 0 {
				// Qualification-only provisioning. Do not change the default layout
				// or pretend a metadata change rewrites existing unpartitioned files.
				db, e := open(ctx)
				if e != nil {
					t.Fatal(e)
				}
				encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
				digest := sha256.Sum256(encoded)
				table := "lake.generic.c_" + hex.EncodeToString(digest[:28])
				_, e = db.ExecContext(ctx, "CREATE SCHEMA lake.generic")
				if e == nil {
					_, e = db.ExecContext(ctx, `CREATE TABLE `+table+` (
						tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR, revision BIGINT,
						operation_id VARCHAR, deleted BOOLEAN, raw_bytes BLOB, content_hash VARCHAR,
						profile_json BLOB, projection_complete BOOLEAN
					) PARTITIONED BY (bucket(16, record_id)) WITH ('format-version'='2',
						'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='false')`)
				}
				db.Close()
				if e != nil {
					t.Fatal(e)
				}
			}
			if err = s.EnsureCollection(ctx, c); err != nil {
				t.Fatal(err)
			}
			a, err := lakerecords.NewAdmission(queueControl(t), s, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.Init(ctx); err != nil {
				t.Fatal(err)
			}
			want := map[string]lakerecords.Mutation{}
			makeWrite := func(i, phase int) lakerecords.Write {
				id := workloadID(c.TenantID, c.CollectionID, i)
				w := newQueueWrite(t, a, c, id, workloadRaw(i, phase))
				old, exists := want[id]
				var rev int64
				if exists {
					rev = old.ExpectedRevision + 1
				}
				want[id] = lakerecords.Mutation{Key: w.Key, OperationID: w.OperationID, ExpectedRevision: rev, Raw: w.Raw}
				return w
			}
			seeded := 0
			for _, size := range []int{256, 2560} {
				for seeded < size {
					var writes []lakerecords.Write
					for i := 0; i < 128; i++ {
						writes = append(writes, makeWrite(seeded+i, 0))
					}
					publishQueue(t, a, writes...)
					seeded += 128
				}
				ns := []int{1}
				if size == 2560 {
					ns = []int{1, 16, 128}
				}
				for _, n := range ns {
					if compacted {
						compactPublicationFixture(t, warehouse, fmt.Sprintf("size-%d-probe-%d", size, n))
					}
					if manifests {
						manifestPublicationFixture(t, warehouse, fmt.Sprintf("size-%d-probe-%d-manifests", size, n))
					}
					before := batchState(t, warehouse)
					oldWant := make(map[string]lakerecords.Mutation, len(want))
					for k, v := range want {
						oldWant[k] = v
					}
					var writes []lakerecords.Write
					for i := 0; i < n; i++ {
						writes = append(writes, makeWrite(i, size+n))
					}
					if _, err = a.Submit(ctx, writes); err != nil {
						t.Fatal(err)
					}
					label := fmt.Sprintf("%d/%d/%d", buckets, size, n)
					phases := map[string]publicationReadCost{}
					starts := map[string]map[string]publicationObjectCost{}
					traced := lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
						if e.Started {
							starts[e.Phase] = meter.snapshot()
							return
						}
						cost := publicationCost(starts[e.Phase], meter.snapshot())
						phases[e.Phase] = cost
						wire, _ := json.Marshal(map[string]any{"case": label, "phase": e.Phase, "cost": cost, "ms": float64(e.Elapsed) / float64(time.Millisecond)})
						t.Logf("pruning_phase %s", wire)
					})
					startCost := meter.snapshot()
					start := time.Now()
					ok, e := a.Step(traced)
					if !ok || e != nil {
						t.Fatalf("case=%s worked=%v err=%v", label, ok, e)
					}
					elapsed := time.Since(start)
					totals[label] = publicationCost(startCost, meter.snapshot())
					durations[label] = elapsed
					wire, _ := json.Marshal(map[string]any{"case": label, "compacted": compacted, "manifests": manifests, "cost": totals[label], "ms": float64(elapsed) / float64(time.Millisecond)})
					t.Logf("publication_total %s", wire)
					results[label] = phases
					after := batchState(t, warehouse)
					t.Logf("pruning_total case=%s ms=%.3f added_files=%d historical_added_files=%d snapshot=%d warehouse=%s", label, float64(elapsed)/float64(time.Millisecond), after.addedFiles, after.totalAddedFiles, after.snapshot, warehouse)
					for _, w := range writes {
						r, e := a.Receipt(ctx, w.Key, w.OperationID)
						if e != nil || !r.Complete || r.PayloadRevision != want[w.Key.RecordID].ExpectedRevision+1 {
							t.Fatalf("receipt mismatch: %v", e)
						}
					}
					assertBatchRows(t, warehouse, after, want)
					// Independently verify the original cut AFTER publication, including
					// exact bytes, profiles, revisions and unchanged unrelated records.
					db, e := open(ctx)
					if e != nil {
						t.Fatal(e)
					}
					rows, e := db.QueryContext(ctx, `SELECT record_id,revision,raw_bytes,profile_json FROM iceberg_scan(?,snapshot_from_id:=?)`, before.path, before.snapshot)
					if e != nil {
						db.Close()
						t.Fatal(e)
					}
					seen := map[string]bool{}
					for rows.Next() {
						var id string
						var rev int64
						var raw, profile []byte
						if e = rows.Scan(&id, &rev, &raw, &profile); e != nil {
							t.Fatal(e)
						}
						m, exists := oldWant[id]
						var p jsonprofile.Summary
						if !exists || seen[id] || rev != m.ExpectedRevision+1 || !bytes.Equal(raw, m.Raw) || json.Unmarshal(profile, &p) != nil || !p.Complete || p.Source.Collection != c || p.Source.Slice != id || p.Source.Snapshot != fmt.Sprint(rev) {
							t.Fatal("pinned raw/profile mismatch")
						}
						seen[id] = true
					}
					e = rows.Err()
					rows.Close()
					db.Close()
					if e != nil || len(seen) != len(oldWant) {
						t.Fatalf("pinned coverage: %d/%d %v", len(seen), len(oldWant), e)
					}
				}
			}
		})
	}
	for _, size := range []int{256, 2560} {
		plain, bucket := results[fmt.Sprintf("0/%d/1", size)], results[fmt.Sprintf("16/%d/1", size)]
		for _, phase := range []string{"heads.read", "batch.heads", "batch.merge", "verify.heads", "verify.projections"} {
			p, pok := plain[phase]
			b, bok := bucket[phase]
			if !pok || !bok || !publicationPruningPasses(p, b) {
				t.Errorf("pruning gate size=%d phase=%s plain=%+v bucket=%+v", size, phase, p, b)
			}
		}
	}
	if compacted {
		for _, size := range []int{256, 2560} {
			p, b := fmt.Sprintf("0/%d/1", size), fmt.Sprintf("16/%d/1", size)
			if totals[b].Download > totals[p].Download || durations[b] > durations[p]*5/4 {
				t.Errorf("whole publication gate size=%d plain=%+v bucket=%+v time=%s/%s", size, totals[p], totals[b], durations[p], durations[b])
			}
		}
		for _, buckets := range []int{0, 16} {
			small, large := fmt.Sprintf("%d/256/1", buckets), fmt.Sprintf("%d/2560/1", buckets)
			if !publicationGrowthPasses(totals[small], totals[large]) {
				t.Errorf("10x growth gate buckets=%d small=%+v large=%+v", buckets, totals[small], totals[large])
			}
		}
	}
}

// One bounded manifest job per probe; no retries to optimize a measured result.
// Data/delete files and every column must survive, including the held old cut.
func manifestPublicationFixture(t *testing.T, warehouse, label string) {
	t.Helper()
	before := batchState(t, warehouse)
	want := compactRows(t, warehouse, before)
	files := manifestLiveFiles(t, warehouse, before)
	r := compactRun(t, warehouse, before.table, label, "-kind", "manifests")
	if r.Replayed || r.Kind != "manifests" {
		t.Fatal("manifest measurement must be a fresh manifest job")
	}
	after := batchState(t, warehouse)
	assertCompactRows(t, warehouse, after, want)
	assertCompactRows(t, warehouse, before, want)
	if !reflect.DeepEqual(files, manifestLiveFiles(t, warehouse, after)) {
		t.Fatal("manifest maintenance changed live data/delete files")
	}
}

func publicationGrowthPasses(small, large publicationReadCost) bool {
	return small.Requests > 0 && small.Download > 0 && large.Requests > 0 && large.Download > 0 &&
		large.Requests <= small.Requests*2 && large.Download <= small.Download*2
}

// Preparation is deliberately outside Step timing, but never free in the report.
// Every pass retains its predecessor and verifies complete row evidence/cuts.
func compactPublicationFixture(t *testing.T, warehouse, label string) {
	t.Helper()
	before := batchState(t, warehouse)
	want := compactRows(t, warehouse, before)
	start := time.Now()
	for i := 0; i < 20; i++ {
		r := compactRun(t, warehouse, before.table, fmt.Sprintf("%s-%02d", label, i))
		if r.Replayed {
			t.Fatal("cannot reuse a maintenance job as a fresh measurement")
		}
		if r.Noop {
			t.Logf("publication_maintenance warehouse=%s case=%s jobs=%d ms=%.3f live_data=%d live_deletes=%d", warehouse, label, i+1, float64(time.Since(start))/float64(time.Millisecond), r.PlannedDataFiles, r.PlannedDeleteFiles)
			assertCompactRows(t, warehouse, batchState(t, warehouse), want)
			assertCompactRows(t, warehouse, before, want)
			return
		}
	}
	t.Fatal("maintenance failed to converge within the frozen 20-job budget")
}

func TestPublicationGrowthGate(t *testing.T) {
	small := publicationReadCost{Requests: 10, Download: 100}
	for _, tc := range []struct {
		large publicationReadCost
		want  bool
	}{{publicationReadCost{Requests: 20, Download: 200}, true}, {publicationReadCost{Requests: 21, Download: 200}, false}, {publicationReadCost{Requests: 20, Download: 201}, false}, {publicationReadCost{}, false}} {
		if got := publicationGrowthPasses(small, tc.large); got != tc.want {
			t.Fatalf("growth gate %+v: got %v want %v", tc.large, got, tc.want)
		}
	}
}
