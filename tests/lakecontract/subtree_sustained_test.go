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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
)

const sustainedWrites = 60
const sustainedWaves = 15

func sustainedReadDue(wave int) time.Duration { return time.Duration(1+4*wave) * time.Second }

func sustainedMemoryEvents() map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(capacityFile("memory.events"), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 {
			out[fields[0]], _ = strconv.ParseInt(fields[1], 10, 64)
		}
	}
	return out
}

func TestSubtreeSustainedSchedule(t *testing.T) {
	if sustainedReadDue(0) != time.Second || sustainedReadDue(sustainedWaves-1) != 57*time.Second {
		t.Fatal("changed frozen offered schedule")
	}
	for _, n := range []int{32780, 32840, 33140} {
		old := volumeWant(n, "sum")
		current := volumeWant(n+sustainedWrites, "sum")
		if current.Count <= old.Count || gradeColdVolume(n+sustainedWrites, "sum", coldArrayRaw, old) == nil {
			t.Fatal("stale current population accepted")
		}
		if err := gradeColdVolume(n+sustainedWrites, "sum", coldArrayRaw, current); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLakeSubtreeSustainedOne(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 32780, 6, false, true, 1)
}

func TestLakeSubtreeSustainedThree(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 32840, 6, false, true, 3)
}

func TestLakeSubtreeSustainedStableClaim(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 32840, 6, false, true, 1)
}

func TestLakeSubtreeStableClaimCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 32900)
}

func TestLakeSubtreeSustainedMemoryBudget(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 32900, 6, false, true, 1)
}

func TestLakeSubtreeMemoryBudgetCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 32960)
}

func TestLakeSubtreeSustainedBatchedInventory(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 32960, 6, false, true, 1)
}

func TestLakeSubtreeBatchedInventoryCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 33020)
}

func TestLakeSubtreeSustainedDeadlineClaim(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 33020, 6, false, true, 1)
}

func TestLakeSubtreeDeadlineClaimCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 33080)
}

func TestLakeSubtreeSustainedByteCache(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 33080, 6, false, true, 1)
}

func TestLakeSubtreeByteCacheCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 33140)
}

func TestLakeSubtreeSustainedThreeReaders(t *testing.T) {
	runLayoutCapacityExperiment(t, false, false, 33140, 6, false, true, 3)
}

func TestLakeSubtreeThreeReadersCurrent(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, false, 33200)
}

// Setup timeout attribution only: no offered traffic or writes. Retain the
// unchanged population and deadline; stop at the first failing current query.
func TestLakeSubtreeByteCacheSetupDiagnostic(t *testing.T) {
	runSubtreeSustainedCurrentPopulation(t, true, 33080)
}

// A failed freshness-envelope gate still needs a current-data correctness check
// after automatic recovery. This does not repeat the offered load or write data.
func TestLakeSubtreeSustainedCurrent(t *testing.T) {
	runSubtreeSustainedCurrent(t, false)
}

func TestLakeSubtreeSustainedDiagnostic(t *testing.T) {
	runSubtreeSustainedCurrent(t, true)
}

func runSubtreeSustainedCurrent(t *testing.T, diagnostic bool) {
	runSubtreeSustainedCurrentPopulation(t, diagnostic, 32840)
}

func runSubtreeSustainedCurrentPopulation(t *testing.T, diagnostic bool, population int) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained-fixture recovery check")
	}
	db := queueControl(t)
	requireLayoutPopulation(t, context.Background(), db, warehouse, population)
	t.Logf("layout_workload_boundary start unix_ms=%d", time.Now().UnixMilli())
	defer func() { t.Logf("layout_workload_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	open := recordOpener(warehouse)
	if diagnostic && os.Getenv("LAKE_SUBTREE_PROBE_IO") == "1" {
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
		before := meter.snapshot()
		defer func() {
			b, _ := json.Marshal(publicationCost(before, meter.snapshot()))
			t.Logf("sustained_current_io %s", b)
		}()
		open = recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(bucket.URL, "http://"))
	}
	s, err := lakerecords.New(open, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	if diagnostic {
		h.executorErrorObserver = func(err error) { t.Logf("sustained_current_error %v", err) }
	}
	h.open()
	defer h.close()
	if diagnostic {
		next := h.server.Config.Handler
		h.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := lakerecords.WithQueryPhaseObserver(r.Context(), func(e lakerecords.QueryPhaseEvent) {
				t.Logf("sustained_current_phase phase=%s end=%v index=%d elapsed_ms=%d", e.Phase, e.End, e.Index, e.Elapsed.Milliseconds())
			})
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
	queries := layoutQueries(t, h)
	if diagnostic {
		queries = queries[:1]
	}
	checkLayoutCurrent(t, h, population, queries)
	if diagnostic {
		return
	}
	t.Logf("subtree_sustained_current exact=3 published=%d new_writes=0", population)
}

// Fixed offered load, not closed-loop traffic. Independent reader engines share
// one bounded app cgroup; this does not simulate independent hosts or per-worker
// cgroups. Publication/profiling concurrency is held constant at one in both arms.
func runSubtreeSustainedTraffic(t *testing.T, h *acceptanceHTTP, n, readers int, meter *publicationMeter, queries []collectionapi.Query, snapshots []collectionapi.QuerySnapshot, endpoints []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	start := time.Now()
	beforeCPU, beforeIO := capacityCPU(), meter.snapshot()
	beforeMemory := sustainedMemoryEvents()
	t.Logf("layout_workload_boundary start unix_ms=%d", start.UnixMilli())
	defer func() { t.Logf("layout_workload_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	type answer struct {
		Wave              int    `json:"wave"`
		Mode              string `json:"mode"`
		LatencyMS         int64  `json:"latency_ms"`
		ScheduleLagMS     int64  `json:"schedule_lag_ms"`
		OverlappingWrites int64  `json:"overlapping_writes"`
		Error             string `json:"error,omitempty"`
		Timeout           bool   `json:"timeout"`
		Wrong             bool   `json:"wrong"`
	}
	type write struct {
		LatencyMS int64  `json:"latency_ms"`
		LagMS     int64  `json:"lag_ms"`
		Error     string `json:"error,omitempty"`
	}
	answers := make(chan answer, sustainedWaves*3)
	writes := make(chan write, sustainedWrites)
	var submitted atomic.Int64
	go func() {
		defer close(writes)
		for i := 0; i < sustainedWrites; i++ {
			due := start.Add(100*time.Millisecond + time.Duration(i)*time.Second)
			if err := workloadWait(ctx, due); err != nil {
				writes <- write{Error: err.Error()}
				return
			}
			began := time.Now()
			out := write{LagMS: began.Sub(due).Milliseconds()}
			if out.LagMS > 250 {
				out.Error = "write schedule lag"
				writes <- out
				return
			}
			admit, stop := context.WithTimeout(ctx, 2*time.Second)
			id := fmt.Sprintf("r%06d", n+i)
			b, err := ingestHTTP(admit, h.server.URL, "exhibitions", id, "POST", "/operations", "", "", 201)
			var op struct {
				Operation string `json:"operation_id"`
			}
			if err == nil {
				err = json.Unmarshal(b, &op)
				if err == nil && op.Operation == "" {
					err = fmt.Errorf("missing operation")
				}
			}
			if err == nil {
				_, err = ingestHTTP(admit, h.server.URL, "exhibitions", id, "PUT", "", coldArrayRaw(n+i), op.Operation, 202)
			}
			stop()
			out.LatencyMS = time.Since(began).Milliseconds()
			if err != nil {
				out.Error = err.Error()
				writes <- out
				return
			}
			submitted.Add(1)
			writes <- out
		}
	}()
	for wave := 0; wave < sustainedWaves; wave++ {
		for k, q := range queries {
			go func(wave, k int, q collectionapi.Query) {
				out := answer{Wave: wave, Mode: q.Plan.Mode}
				due := start.Add(sustainedReadDue(wave))
				if err := workloadWait(ctx, due); err != nil {
					out.Error = err.Error()
					answers <- out
					return
				}
				began, before := time.Now(), submitted.Load()
				out.ScheduleLagMS = began.Sub(due).Milliseconds()
				if out.ScheduleLagMS > 250 {
					out.Error = "read schedule lag"
					answers <- out
					return
				}
				wire, _ := json.Marshal(map[string]any{"token": snapshots[k].Token, "query": q})
				b, err := volumeReplay(ctx, endpoints[k%len(endpoints)], wire)
				out.LatencyMS = time.Since(began).Milliseconds()
				out.OverlappingWrites = submitted.Load() - before
				if err != nil {
					out.Error = err.Error()
					out.Timeout = volumeReplayTimeout(err)
				} else {
					var got collectionapi.Result
					err = json.Unmarshal(b, &got)
					if err == nil {
						err = gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got)
					}
					if err != nil {
						out.Error = err.Error()
						out.Wrong = true
					}
				}
				answers <- out
			}(wave, k, q)
		}
	}
	ages := map[string]*ingestQueueAge{}
	var peak ingestBacklog
	var memory int64
	var results []answer
	var admissions []write
	var samples []map[string]any
	var failures []string
	var lastWrite, drained time.Time
	var final ingestBacklog
	var nextLog time.Duration
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	writeCh := writes
	for {
		select {
		case out := <-answers:
			results = append(results, out)
			wire, _ := json.Marshal(out)
			t.Logf("sustained_answer %s", wire)
		case out, ok := <-writeCh:
			if !ok {
				writeCh = nil
				lastWrite = time.Now()
			} else {
				admissions = append(admissions, out)
			}
		case <-tick.C:
			b, err := sampleIngest(ctx, h, ages)
			if err != nil {
				failures = append(failures, err.Error())
				cancel()
			} else {
				final = b
				peak.Pending = max(peak.Pending, b.Pending)
				peak.SchemaPending = max(peak.SchemaPending, b.SchemaPending)
				peak.PublicationAgeMS = max(peak.PublicationAgeMS, b.PublicationAgeMS)
				peak.SchemaAgeMS = max(peak.SchemaAgeMS, b.SchemaAgeMS)
				if !lastWrite.IsZero() && drained.IsZero() && b.Pending == 0 && b.SchemaPending == 0 {
					drained = time.Now()
				}
			}
			m, _ := strconv.ParseInt(capacityFile("memory.current"), 10, 64)
			memory = max(memory, m)
			if time.Since(start) >= nextLog {
				sample := map[string]any{"elapsed_ms": time.Since(start).Milliseconds(), "admitted": submitted.Load(), "completed_reads": len(results), "backlog": b, "memory_bytes": m}
				samples = append(samples, sample)
				wire, _ := json.Marshal(sample)
				t.Logf("sustained_backlog %s", wire)
				nextLog += 5 * time.Second
			}
		case <-ctx.Done():
			failures = append(failures, "workload deadline")
		}
		if ctx.Err() != nil || (writeCh == nil && len(results) == sustainedWaves*len(queries) && (!drained.IsZero() || time.Since(lastWrite) > 15*time.Second)) {
			break
		}
	}
	// Join bounded senders even on a sampling/deadline failure. Never leave HTTP
	// clients active while fixture readers or retained sessions are being closed.
	if ctx.Err() != nil {
		if writeCh != nil {
			for out := range writeCh {
				admissions = append(admissions, out)
			}
		}
		for len(results) < sustainedWaves*len(queries) {
			results = append(results, <-answers)
		}
	}
	for _, out := range admissions {
		if out.Error != "" {
			failures = append(failures, out.Error)
		}
	}
	passed, wrong, timeouts := 0, 0, 0
	for _, out := range results {
		if out.Error == "" {
			passed++
		} else {
			failures = append(failures, out.Error)
		}
		if out.Wrong {
			wrong++
		}
		if out.Timeout {
			timeouts++
		}
	}
	drainMS := int64(-1)
	if !drained.IsZero() {
		drainMS = drained.Sub(lastWrite).Milliseconds()
	}
	if submitted.Load() != sustainedWrites {
		failures = append(failures, "missing writes")
	}
	if drainMS < 0 || drainMS > 15000 {
		failures = append(failures, "backlog did not drain within 15s of last admission")
	}
	if peak.Pending > 16 || peak.PublicationAgeMS > 15000 || peak.SchemaAgeMS > 30000 {
		failures = append(failures, "backlog envelope exceeded")
	}
	if final.Pending != 0 || final.SchemaPending != 0 {
		failures = append(failures, "final backlog not empty")
	}
	memoryEvents := sustainedMemoryEvents()
	for k, v := range beforeMemory {
		memoryEvents[k] -= v
	}
	for _, k := range []string{"max", "oom", "oom_kill"} {
		v, ok := memoryEvents[k]
		if !ok || v != 0 {
			failures = append(failures, "memory pressure or missing counter: "+k)
		}
	}
	afterCPU := capacityCPU()
	for k, v := range beforeCPU {
		afterCPU[k] -= v
	}
	metrics := map[string]any{"readers": readers, "background_worker_sets": 1, "initial_rows": n, "offered_writes": sustainedWrites, "writes": submitted.Load(), "offered_reads": sustainedWaves * 3, "exact_reads": passed, "wrong_reads": wrong, "timeouts": timeouts, "elapsed_ms": time.Since(start).Milliseconds(), "drain_ms": drainMS, "peak_backlog": peak, "final_backlog": final, "memory_peak_sampled": memory, "memory_event_deltas": memoryEvents, "cpu_stat": afterCPU, "io": publicationCost(beforeIO, meter.snapshot()), "answers": results, "admissions": admissions, "samples": samples, "failures": failures}
	wire, _ := json.Marshal(metrics)
	t.Logf("subtree_sustained_metrics %s", wire)
	if len(failures) > 0 {
		t.Fatalf("sustained capacity failed: %v", failures)
	}
	requireLayoutPopulation(t, ctx, h.db, h.warehouse, n+sustainedWrites)
	checkLayoutCurrent(t, h, n+sustainedWrites, queries)
}
