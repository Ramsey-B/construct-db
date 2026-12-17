package lakecontract

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

// Independent API/readers use the existing shared control/catalog/bucket ports.
// This tests added execution capacity, not independent process/host failures.
func TestLakeLayoutCapacity(t *testing.T) {
	runLayoutCapacity(t, false, false, 8204)
}

func TestLakeLayoutReadDiagnostic(t *testing.T) {
	runLayoutCapacity(t, true, false, 8216)
}

func TestLakeLayoutScanAttribution(t *testing.T) {
	runLayoutCapacity(t, true, true, 8216)
}

func TestLakeLayoutScanCapacity(t *testing.T) {
	runLayoutCapacity(t, false, false, 8216)
}

func TestLakeLayoutMatchProfile(t *testing.T) {
	runLayoutCapacity(t, true, true, 8228)
}

func TestLakeLayoutMatchCapacity(t *testing.T) {
	runLayoutCapacity(t, false, false, 8228)
}

func TestLakeSourceCheckProfile(t *testing.T)  { runLayoutCapacity(t, true, true, 16408) }
func TestLakeSourceCheckCold(t *testing.T)     { runLayoutCapacity(t, true, true, 16408) }
func TestLakeSourceCheckCapacity(t *testing.T) { runLayoutCapacity(t, false, false, 16408) }

func TestLakeQueryStageCold(t *testing.T)     { runLayoutCapacity(t, true, true, 16420) }
func TestLakeQueryStageCapacity(t *testing.T) { runLayoutCapacity(t, false, false, 16420) }

func TestLakeQueryQueueAttribution(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacity(t, false, false, 16432)
}

func TestLakeQueryAddedComputeCold(t *testing.T) { runLayoutCapacityCPU(t, true, true, 16444, 6) }
func TestLakeQueryAddedCompute(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacityCPU(t, false, false, 16444, 6)
}

func TestLakeQueryOfferedBaseline(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacityLoad(t, false, false, 16456, 4, true)
}

func TestLakeQueryOfferedAdded(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacityLoad(t, false, false, 16468, 6, true)
}

func TestLakeTwoGiBCold(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_OBSERVE_ERROR", "1")
	runLayoutCapacityCPU(t, true, true, 32768, 6)
}

func TestLakeTwoGiBFailureDiagnostic(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_DIAGNOSE_ERROR", "1")
	runLayoutCapacityCPU(t, true, true, 32768, 6)
}

func TestLakeTwoGiBLoad(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacityLoad(t, false, false, 32768, 6, true)
}

func runLayoutCapacity(t *testing.T, diagnostic, attribution bool, n int) {
	runLayoutCapacityCPU(t, diagnostic, attribution, n, 4)
}

func runLayoutCapacityCPU(t *testing.T, diagnostic, attribution bool, n, cpu int) {
	runLayoutCapacityLoad(t, diagnostic, attribution, n, cpu, false)
}

func runLayoutCapacityLoad(t *testing.T, diagnostic, attribution bool, n, cpu int, nineReadLoad bool) {
	runLayoutCapacityPhysical(t, diagnostic, attribution, n, cpu, nineReadLoad, false)
}

func runLayoutCapacityPhysical(t *testing.T, diagnostic, attribution bool, n, cpu int, nineReadLoad, subtree bool) {
	runLayoutCapacityExperiment(t, diagnostic, attribution, n, cpu, nineReadLoad, subtree, 0)
}

func runLayoutCapacityExperiment(t *testing.T, diagnostic, attribution bool, n, cpu int, nineReadLoad, subtree bool, sustainedReaders int) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained-layout capacity comparison")
	}
	if (cpu != 4 && cpu != 6) || capacityFile("cpu.max") != strconv.Itoa(cpu)+"00000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("requires frozen CPU count and unchanged2GiB", cpu)
	}
	if volumeDiskKiB(t) < 2<<20 {
		t.Fatal("disk stop guard")
	}
	db := queueControl(t)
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
	bucket := httptest.NewServer(proxy)
	defer bucket.Close()
	s, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(bucket.URL, "http://")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	if subtree {
		s = s.WithSubtreeProjections()
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	var replicas []*acceptanceHTTP
	var endpoints []string
	var rangeMu sync.Mutex
	rangePhases := map[string]int64{}
	rangeBuilds := map[int64]bool{}
	rangeTurns, rangeMerged, rangeRestored := 0, 0, 0
	cacheWork := map[string]int64{}
	if sustainedReaders != 0 {
		defer func() {
			rangeMu.Lock()
			defer rangeMu.Unlock()
			wire, _ := json.Marshal(map[string]any{"turns": rangeTurns, "builds": len(rangeBuilds), "merged_units": rangeMerged, "restored_units": rangeRestored, "phase_us": rangePhases})
			t.Logf("sustained_schema_work %s", wire)
			wire, _ = json.Marshal(cacheWork)
			t.Logf("sustained_metadata_cache %s", wire)
		}()
	}
	readers := 3
	if sustainedReaders != 0 {
		if sustainedReaders != 1 && sustainedReaders != 3 {
			t.Fatal("invalid sustained reader count")
		}
		readers = sustainedReaders
	}
	for i := 0; i < readers; i++ {
		h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
		if sustainedReaders != 0 {
			h.metadataCacheObserver = func(e lakerecords.MetadataCacheEvent) {
				rangeMu.Lock()
				defer rangeMu.Unlock()
				if e.Hit {
					cacheWork["hits"]++
				}
				if e.Miss {
					cacheWork["misses"]++
				}
				if e.Written {
					cacheWork["writes"]++
				}
				cacheWork["evicted"] += e.Evicted
				cacheWork["lookup_us"] += e.Lookup.Microseconds()
				cacheWork["load_us"] += e.Load.Microseconds()
				cacheWork["write_us"] += e.Write.Microseconds()
			}
			h.rangeObserver = func(v schemacatalog.RangeTiming) {
				rangeMu.Lock()
				defer rangeMu.Unlock()
				rangeTurns++
				if v.BuildID != 0 {
					rangeBuilds[v.BuildID] = true
				}
				rangeMerged += v.Merged
				rangeRestored += v.ReusedUnits
				for phase, d := range v.Phases {
					rangePhases[phase] += d.Microseconds()
				}
			}
		}
		if os.Getenv("LAKE_LAYOUT_DIAGNOSE_ERROR") == "1" || os.Getenv("LAKE_LAYOUT_OBSERVE_ERROR") == "1" {
			h.executorErrorObserver = func(err error) { t.Logf("cold_stage_error type=%T error=%v", err, err) }
		}
		h.open()
		h.stop() // Initialize serially, before starting the offered-load interval.
		h.stop = nil
		if attribution {
			h.server.Config.Handler = observeLayoutPhases(t, h.server.Config.Handler, meter)
		}
		if os.Getenv("LAKE_LAYOUT_REQUEST_TIMING") == "1" {
			h.server.Config.Handler = observeLayoutRequests(h.server.Config.Handler, i, func(trace layoutRequestTrace) {
				wire, err := json.Marshal(trace)
				if err != nil {
					t.Error(err)
					return
				}
				t.Logf("layout_request %s", wire)
			})
		}
		defer h.close()
		replicas = append(replicas, h)
		endpoints = append(endpoints, h.server.URL)
	}
	for i, h := range replicas {
		// Isolate query-reader capacity: one publisher/profiler in both arms.
		if sustainedReaders != 0 && i != 0 {
			continue
		}
		h.startWorkers()
	}
	h := replicas[0]
	// Frozen population includes prior trial writes. Never delete/reset data to
	// make the next resource comparison easier.
	requireLayoutPopulation(t, context.Background(), db, warehouse, n)
	queries := layoutQueries(t, h)
	if os.Getenv("LAKE_LAYOUT_DIAGNOSE_ERROR") == "1" {
		queries = queries[:1] // Exactly one diagnostic count, including unexpected success.
	}
	var snapshots []collectionapi.QuerySnapshot
	for k, q := range queries {
		reader := h
		if sustainedReaders != 0 {
			reader = replicas[k%len(replicas)]
		}
		if attribution {
			reader = replicas[k] // Fresh engine for each serial query, not warmed reuse.
		}
		start, before := time.Now(), meter.snapshot()
		// Schema publication can finish between planning and snapshot start.
		// Rebind once on an explicit generation conflict, as for current replay;
		// never wait for schema readiness or retry unavailable/timeout responses.
		var b []byte
		for attempt := 0; attempt < 2; attempt++ {
			code, wire := reader.call("primary", "exhibitions", "POST", "/queries/snapshots/start", q, "")
			if code == 200 {
				b = wire
				break
			}
			if attempt == 0 && layoutRebindableConflict(code, wire) {
				q = rebindLayoutQuery(t, reader, q)
				t.Logf("layout_snapshot_rebind mode=%s attempt=1", q.Plan.Mode)
				continue
			}
			t.Fatalf("snapshot start status=%d mode=%s body=%s", code, q.Plan.Mode, wire)
		}
		queries[k] = q
		var got collectionapi.Result
		if json.Unmarshal(b, &got) != nil || got.Snapshot == nil {
			t.Fatal("missing retained result")
		}
		if err := gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got); err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, *got.Snapshot)
		if attribution {
			cost, _ := json.Marshal(publicationCost(before, meter.snapshot()))
			t.Logf("layout_attribution_result mode=%s rows=%d exact=true elapsed_ms=%d io=%s", q.Plan.Mode, n, time.Since(start).Milliseconds(), cost)
			if subtree {
				// Prior same-volume raw path transferred ~1.64 GB per query.
				// Require at least fourfold improvement, including raw hydration.
				if publicationCost(before, meter.snapshot()).ParquetBytes > 400_000_000 {
					t.Fatal("compact path did not reduce source-byte cost fourfold")
				}
			}
		}
	}
	if attribution {
		for k, snapshot := range snapshots {
			replicas[k].expect("primary", snapshot.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": snapshot.Token}, "", 204)
		}
		return
	}
	t.Logf("layout_capacity warehouse=%s rows=%d readers=%d cpu=%d memory=2GiB per_engine=256MB threads=2 diagnostic=%v", warehouse, n, readers, cpu, diagnostic)
	if diagnostic {
		// One wave without writes isolates execution/storage contention. Keep all
		// reader engines and schema workers; no timeout/memory/semantic changes.
		before, cpu, start := meter.snapshot(), capacityCPU(), time.Now()
		var wg sync.WaitGroup
		for k, q := range queries {
			wg.Add(1)
			go func(k int, q collectionapi.Query) {
				defer wg.Done()
				wire, _ := json.Marshal(map[string]any{"token": snapshots[k].Token, "query": q})
				b, err := volumeReplay(context.Background(), endpoints[k], wire)
				var got collectionapi.Result
				if err == nil {
					err = json.Unmarshal(b, &got)
				}
				if err == nil {
					err = gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got)
				}
				t.Logf("layout_read_diagnostic mode=%s elapsed_ms=%d exact=%v error=%v", q.Plan.Mode, time.Since(start).Milliseconds(), err == nil, err)
				if err != nil {
					t.Error(err)
				}
			}(k, q)
		}
		wg.Wait()
		after := capacityCPU()
		for k, v := range cpu {
			after[k] -= v
		}
		b, _ := json.Marshal(map[string]any{"elapsed_ms": time.Since(start).Milliseconds(), "cpu_stat": after, "io": publicationCost(before, meter.snapshot())})
		t.Logf("layout_read_diagnostic_metrics %s", b)
	} else if sustainedReaders != 0 {
		runSubtreeSustainedTraffic(t, h, n, sustainedReaders, meter, queries, snapshots, endpoints)
	} else {
		runVolumeTrafficOptions(t, h, n, strconv.Itoa(cpu), meter, queries, snapshots, volumeQualification{raw: coldArrayRaw, layoutLoad: true, nineReadLoad: nineReadLoad, replayEndpoints: endpoints})
	}
	for _, snapshot := range snapshots {
		h.expect("primary", snapshot.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": snapshot.Token}, "", 204)
	}
}

func observeLayoutPhases(t *testing.T, next http.Handler, meter *publicationMeter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var before map[string]publicationObjectCost
		var cpu map[string]int64
		var profile *os.File
		ctx := lakerecords.WithQueryPhaseObserver(r.Context(), func(e lakerecords.QueryPhaseEvent) {
			// Legacy aggregate attribution measures outer acquire (including
			// queue). Request-local traces separately retain both nested intervals.
			if e.Phase == "engine_queue" {
				return
			}
			if !e.End {
				dir := ""
				if e.Phase == "matching" || e.Phase == "matching_page" {
					dir = os.Getenv("LAKE_MATCH_PROFILE_DIR")
				} else if e.Phase == "source_check" && e.Index == 0 {
					dir = os.Getenv("LAKE_SOURCE_PROFILE_DIR")
				}
				if dir != "" {
					var err error
					profile, err = os.CreateTemp(dir, "lake-"+e.Phase+"-*.pprof")
					if err != nil {
						t.Error(err)
						return
					}
					if err = pprof.StartCPUProfile(profile); err != nil {
						profile.Close()
						profile = nil
						t.Error(err)
						return
					}
					t.Logf("query_profile phase=%s path=%s", e.Phase, profile.Name())
				}
				before, cpu = meter.snapshot(), capacityCPU()
				return
			}
			after := capacityCPU()
			for k, v := range cpu {
				after[k] -= v
			}
			b, _ := json.Marshal(map[string]any{"phase": e.Phase, "index": e.Index, "elapsed_ms": e.Elapsed.Milliseconds(), "cpu_stat": after, "io": publicationCost(before, meter.snapshot())})
			t.Logf("layout_phase %s", b)
			if profile != nil {
				pprof.StopCPUProfile()
				if err := profile.Close(); err != nil {
					t.Error(err)
				}
				profile = nil
			}
		})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
