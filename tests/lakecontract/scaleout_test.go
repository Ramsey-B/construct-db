package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
)

const scaleoutToken = "scaleout-local-qualification-token"

// One bounded local reproduction exposes the executor error that public HTTP
// deliberately sanitizes. No writes, worker loops or altered engine budgets.
func TestLakeScaleoutPageDiagnostic(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCALEOUT_PAGE_DIAGNOSTIC") != "1" {
		t.Skip("explicit failed page diagnosis")
	}
	warehouse := os.Getenv("LAKE_SCALEOUT_WAREHOUSE")
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	s = s.WithSubtreeProjections()
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, noWorkers: true, executorErrorObserver: func(err error) { t.Logf("page_executor_error %v", err) }}
	h.open()
	defer h.close()
	q := layoutQueries(t, h)[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1]
	q.Limits.Rows = 1
	h.expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
}

// Test-only engine traffic meter, on the existing private Docker network. No
// routing/storage protocol is added to the product. Catalog-internal requests
// bypass this meter and remain included in the separate service counters.
func TestLakeScaleoutBucketMeter(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_METER") != "1" {
		t.Skip("explicit private meter")
	}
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
	baseline := meter.snapshot()
	fault := &scaleoutBucketFault{origin: os.Getenv("LAKE_SCALEOUT_FAULT_ORIGIN")}
	// At most sixteen fixture origins plus an overflow bucket, not object paths.
	// Wall time includes streaming the body through this meter; concurrent
	// durations overlap and are not CPU time or end-to-end relay latency.
	type timing struct{ Requests, TotalUS, MaxUS, Over100MS, DownloadBytes, UploadBytes int64 }
	var timingMu sync.Mutex
	timings := map[string]timing{}
	srv := &http.Server{Addr: ":19000", ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fault.control(w, r) {
			return
		}
		if r.URL.Path == "/__qualification/metrics" {
			timingMu.Lock()
			defer timingMu.Unlock()
			_ = json.NewEncoder(w).Encode(struct {
				publicationReadCost
				Timings map[string]timing `json:"origin_timings"`
			}{publicationCost(baseline, meter.snapshot()), timings})
			return
		}
		start := time.Now()
		fault.wait(r)
		counted := &scaleoutMeterWriter{ResponseWriter: w}
		var uploaded atomic.Int64
		if r.Body != nil {
			r.Body = &publicationBody{r.Body, func(n int) { uploaded.Add(int64(n)) }}
		}
		proxy.ServeHTTP(counted, r)
		elapsed := time.Since(start).Microseconds()
		origin, _, _ := net.SplitHostPort(r.RemoteAddr)
		timingMu.Lock()
		defer timingMu.Unlock()
		if _, exists := timings[origin]; !exists && len(timings) >= 16 {
			origin = "overflow"
		}
		v := timings[origin]
		v.Requests++
		v.DownloadBytes += counted.bytes
		v.UploadBytes += uploaded.Load()
		v.TotalUS += elapsed
		v.MaxUS = max(v.MaxUS, elapsed)
		if elapsed > 100000 {
			v.Over100MS++
		}
		timings[origin] = v
	})}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	t.Log("private engine S3 meter listening on :19000")
	select {
	case <-ctx.Done():
	case err := <-done:
		t.Fatal(err)
	}
	stop, end := context.WithTimeout(context.Background(), 5*time.Second)
	defer end()
	if err := srv.Shutdown(stop); err != nil {
		t.Error(err)
	}
}

// Only adapt the historical oracle's fixture credential to real host auth.
// No schema, execution, readiness or workers are replaced by test wiring.
func scaleoutClients(t *testing.T) ([]*acceptanceHTTP, int) {
	t.Helper()
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCALEOUT_ENDPOINTS") == "" {
		t.Skip("explicit cross-host qualification")
	}
	n, err := strconv.Atoi(os.Getenv("LAKE_SCALEOUT_POPULATION"))
	if err != nil || n < 33200 {
		t.Fatal("explicit retained population required")
	}
	db, err := sql.Open("pgx", os.Getenv("LAKE_SCALEOUT_CONTROL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(2)
	t.Cleanup(func() { db.Close() })
	warehouse := os.Getenv("LAKE_SCALEOUT_WAREHOUSE")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	requireLayoutPopulation(t, ctx, db, warehouse, n)
	var clients []*acceptanceHTTP
	for _, endpoint := range strings.Split(os.Getenv("LAKE_SCALEOUT_ENDPOINTS"), ",") {
		target, err := url.Parse(endpoint)
		if err != nil || target.Scheme != "http" {
			t.Fatal("invalid fixture endpoint")
		}
		proxy := httputil.NewSingleHostReverseProxy(target)
		direct := proxy.Director
		proxy.Director = func(r *http.Request) { direct(r); r.Header.Set("Authorization", "Bearer "+scaleoutToken) }
		server := httptest.NewServer(proxy)
		t.Cleanup(server.Close)
		clients = append(clients, &acceptanceHTTP{t: t, warehouse: warehouse, db: db, server: server})
	}
	if len(clients) < 1 || len(clients) > 2 {
		t.Fatal("one or two replicas required")
	}
	return clients, n
}

// Read-only recovery check after a stopped capacity arm. Never retroactively
// changes its freshness verdict or starts another offered-load schedule.
func TestLakeScaleoutCurrent(t *testing.T) {
	clients, n := scaleoutClients(t)
	queries := layoutQueries(t, clients[0])
	for _, h := range clients {
		checkLayoutCurrent(t, h, n, queries)
	}
	t.Logf("scaleout_current exact=%d population=%d", len(clients)*3, n)
}

func TestLakeScaleoutConnectivity(t *testing.T) {
	clients, n := scaleoutClients(t)
	if len(clients) != 2 {
		t.Fatal("two hosts required")
	}
	queries := layoutQueries(t, clients[0])
	for _, h := range clients {
		checkLayoutCurrent(t, h, n, queries)
	}
	q := queries[2]
	q.Plan.Predicates = q.Plan.Predicates[:len(q.Plan.Predicates)-1] // Remove only recordKey=r000000.
	q.Limits.Rows = 1
	var page collectionapi.RecordPage
	began := time.Now()
	b := clients[0].expect("primary", "exhibitions", "POST", "/queries/pages/start", q, "", 200)
	t.Logf("scaleout_page replica=0 elapsed_ms=%d", time.Since(began).Milliseconds())
	if json.Unmarshal(b, &page) != nil || len(page.Records) != 1 || page.Records[0].ID != "r000000" || page.Records[0].Raw != coldArrayRaw(0) || page.NextCursor == "" {
		t.Fatal("first exact cursor page")
	}
	began = time.Now()
	b = clients[1].expect("primary", "exhibitions", "POST", "/queries/pages/continue", map[string]string{"cursor": page.NextCursor}, "", 200)
	t.Logf("scaleout_page replica=1 elapsed_ms=%d", time.Since(began).Milliseconds())
	page = collectionapi.RecordPage{}
	if json.Unmarshal(b, &page) != nil || len(page.Records) != 1 || page.Records[0].ID != "r000001" || page.Records[0].Raw != coldArrayRaw(1) || page.NextCursor == "" {
		t.Fatal("cross-kernel exact cursor page")
	}
	clients[1].expect("primary", "exhibitions", "POST", "/queries/pages/close", map[string]string{"cursor": page.NextCursor}, "", 204)
	t.Logf("scaleout_connectivity exact_queries=6 exact_cross_kernel_pages=2 population=%d", n)
}

type scaleoutAnswer struct {
	Wave      int    `json:"wave"`
	Started   bool   `json:"started"`
	Replica   int    `json:"replica"`
	Mode      string `json:"mode"`
	LatencyMS int64  `json:"latency_ms"`
	LagMS     int64  `json:"lag_ms"`
	Error     string `json:"error,omitempty"`
	Wrong     bool   `json:"wrong"`
}

func TestLakeScaleoutCapacity(t *testing.T) {
	runScaleoutSchedule(t, 60, 15)
}

// Bounded attribution only: same arrival rate, engine limits, background work
// and snapshot preparation as the failed arm, but just its first ten waves.
// Never counted as passing the full capacity gate.
func TestLakeScaleoutEarlyProfile(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_EARLY_PROFILE") != "1" {
		t.Skip("explicit early-wave attribution")
	}
	runScaleoutSchedule(t, 20, 5)
}

func runScaleoutSchedule(t *testing.T, seconds, wavesPerReplica int) {
	t.Helper()
	clients, n := scaleoutClients(t)
	queries := layoutQueries(t, clients[0])
	var snapshots []collectionapi.QuerySnapshot
	for _, q := range queries {
		var got collectionapi.Result
		b := clients[0].expect("primary", "exhibitions", "POST", "/queries/snapshots/start", q, "", 200)
		if json.Unmarshal(b, &got) != nil || got.Snapshot == nil {
			t.Fatal("retained snapshot required")
		}
		if err := gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got); err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, *got.Snapshot)
	}
	defer func() {
		for _, s := range snapshots {
			clients[0].expect("primary", "exhibitions", "POST", "/queries/snapshots/close", map[string]string{"token": s.Token}, "", 204)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	waves := wavesPerReplica * len(clients)
	start := time.Now()
	t.Logf("scaleout_boundary start unix_ms=%d population=%d replicas=%d", start.UnixMilli(), n, len(clients))
	var endOnce sync.Once
	endBoundary := func() { endOnce.Do(func() { t.Logf("scaleout_boundary end unix_ms=%d", time.Now().UnixMilli()) }) }
	defer endBoundary()
	answers := make(chan scaleoutAnswer, waves*3)
	writeDone := make(chan error, 1)
	var writeMS []int64
	var lastWrite time.Time
	go func() {
		for i := 0; i < seconds; i++ {
			due := start.Add(100*time.Millisecond + time.Duration(i)*time.Second)
			if err := workloadWait(ctx, due); err != nil {
				writeDone <- err
				return
			}
			began := time.Now()
			if began.Sub(due) > 250*time.Millisecond {
				writeDone <- fmt.Errorf("write schedule lag")
				return
			}
			admit, stop := context.WithTimeout(ctx, 2*time.Second)
			id := fmt.Sprintf("r%06d", n+i)
			b, err := ingestHTTP(admit, clients[0].server.URL, "exhibitions", id, "POST", "/operations", "", "", 201)
			var op struct {
				Operation string `json:"operation_id"`
			}
			if err == nil {
				err = json.Unmarshal(b, &op)
				if op.Operation == "" {
					err = fmt.Errorf("missing operation")
				}
			}
			if err == nil {
				_, err = ingestHTTP(admit, clients[0].server.URL, "exhibitions", id, "PUT", "", coldArrayRaw(n+i), op.Operation, 202)
			}
			stop()
			if err != nil {
				writeDone <- err
				return
			}
			writeMS = append(writeMS, time.Since(began).Milliseconds())
		}
		lastWrite = time.Now()
		writeDone <- nil
	}()
	var wg sync.WaitGroup
	for wave := 0; wave < waves; wave++ {
		for k, q := range queries {
			wg.Add(1)
			go func(wave, k int, q collectionapi.Query) {
				defer wg.Done()
				out := scaleoutAnswer{Wave: wave, Replica: (wave*3 + k) % len(clients), Mode: q.Plan.Mode}
				due := start.Add(time.Second + time.Duration(wave*seconds)*time.Second/time.Duration(waves))
				if err := workloadWait(ctx, due); err != nil {
					out.Error = err.Error()
					answers <- out
					return
				}
				began := time.Now()
				out.LagMS = began.Sub(due).Milliseconds()
				if out.LagMS > 250 {
					out.Error = "read schedule lag"
					answers <- out
					return
				}
				wire, _ := json.Marshal(map[string]any{"token": snapshots[k].Token, "query": q})
				out.Started = true
				read, stop := context.WithTimeout(ctx, 20*time.Second)
				b, err := volumeReplay(read, clients[out.Replica].server.URL, wire)
				stop()
				out.LatencyMS = time.Since(began).Milliseconds()
				if err == nil {
					var got collectionapi.Result
					err = json.Unmarshal(b, &got)
					if err == nil {
						err = gradeColdVolume(n, q.Plan.Mode, coldArrayRaw, got)
					}
					out.Wrong = err != nil
				}
				if err != nil {
					out.Error = err.Error()
				}
				answers <- out
			}(wave, k, q)
		}
	}
	go func() { wg.Wait(); close(answers) }()
	var results []scaleoutAnswer
	var failures []string
	var peak, final ingestBacklog
	peakConnections := 0
	ages := map[string]*ingestQueueAge{}
	writeFinished := false
	drainMS := int64(-1)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case answer, ok := <-answers:
			if !ok {
				answers = nil
			} else {
				results = append(results, answer)
				wire, _ := json.Marshal(answer)
				t.Logf("scaleout_answer %s", wire)
			}
		case err := <-writeDone:
			writeFinished = true
			writeDone = nil
			if err != nil {
				failures = append(failures, err.Error())
				cancel()
			}
		case <-ticker.C:
			b, err := sampleIngest(ctx, clients[0], ages)
			if err != nil {
				failures = append(failures, err.Error())
				cancel()
				break
			}
			final = b
			var connections int
			if err := clients[0].db.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()").Scan(&connections); err != nil {
				failures = append(failures, "connection telemetry failed")
				cancel()
				break
			}
			peakConnections = max(peakConnections, connections)
			peak.Pending = max(peak.Pending, b.Pending)
			peak.SchemaPending = max(peak.SchemaPending, b.SchemaPending)
			peak.PublicationAgeMS = max(peak.PublicationAgeMS, b.PublicationAgeMS)
			peak.SchemaAgeMS = max(peak.SchemaAgeMS, b.SchemaAgeMS)
			if writeFinished && b.Pending == 0 && b.SchemaPending == 0 && drainMS < 0 {
				drainMS = time.Since(lastWrite).Milliseconds()
			}
		case <-ctx.Done():
		}
		if ctx.Err() != nil || (writeFinished && answers == nil && (drainMS >= 0 || time.Since(lastWrite) > 15*time.Second)) {
			break
		}
	}
	if ctx.Err() != nil {
		failures = append(failures, "workload deadline/cancellation")
		if writeDone != nil {
			<-writeDone
		}
		if answers != nil {
			for answer := range answers {
				results = append(results, answer)
			}
		}
	}
	for _, r := range results {
		if r.Error != "" {
			failures = append(failures, r.Error)
		}
	}
	if len(writeMS) != seconds || len(results) != waves*3 {
		failures = append(failures, "missing scheduled work")
	}
	if drainMS < 0 || drainMS > 15000 || peak.PublicationAgeMS > 15000 || peak.SchemaAgeMS > 30000 || final.Pending != 0 || final.SchemaPending != 0 {
		failures = append(failures, "freshness/drain envelope")
	}
	var latencies []int64
	started, exact := 0, 0
	for _, r := range results {
		if r.Started {
			started++
		}
		if r.Started && r.Error == "" {
			exact++
			latencies = append(latencies, r.LatencyMS)
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	metrics := map[string]any{"replicas": len(clients), "initial_rows": n, "writes": len(writeMS), "reads_scheduled": waves * 3, "reads_started": started, "exact_reads": exact, "canceled_before_start": len(results) - started, "elapsed_ms": time.Since(start).Milliseconds(), "drain_ms": drainMS, "peak_backlog": peak, "final_backlog": final, "answers": results, "write_ms": writeMS, "failures": failures, "latency_population": "successful exact reads only"}
	if len(latencies) > 0 {
		metrics["p50_ms"] = latencies[len(latencies)/2]
		metrics["p95_ms"] = latencies[(len(latencies)*95-1)/100]
		metrics["max_ms"] = latencies[len(latencies)-1]
	}
	metrics["peak_control_connections"] = peakConnections
	wire, _ := json.Marshal(metrics)
	t.Logf("scaleout_metrics %s", wire)
	endBoundary()
	if len(failures) > 0 {
		t.Fatalf("scale-out capacity failed: %v", failures)
	}
	requireLayoutPopulation(t, context.Background(), clients[0].db, clients[0].warehouse, n+seconds)
	for _, h := range clients {
		checkLayoutCurrent(t, h, n+seconds, queries)
	}
	t.Logf("scaleout_fresh exact=%d population=%d", len(clients)*3, n+seconds)
}
