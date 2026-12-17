package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

const volumeAnchor = `{"exact":0.123456789123456781,"items":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}`

type volumeReport struct {
	Run                        string  `json:"run"`
	Cycles                     int     `json:"cycles"`
	Writers                    int     `json:"writers"`
	Readers                    int     `json:"readers"`
	RevisionsPerWriter         int     `json:"revisions_per_writer"`
	Requests                   int     `json:"requests"`
	P50MS                      float64 `json:"p50_ms"`
	P95MS                      float64 `json:"p95_ms"`
	MaxMS                      float64 `json:"max_ms"`
	ElapsedSeconds             float64 `json:"elapsed_seconds"`
	Generation                 string  `json:"generation"`
	SwitchDuringLoad           bool    `json:"switch_observed_during_load"`
	CoordinatedIdleMS          int     `json:"coordinated_idle_ms"`
	RecreatedContainerVerified bool    `json:"recreated_container_verified"`
}

// Opt-in: a real app process, local Parquet archives and catalog on a Docker
// named volume. Separate run/verify containers exercise persistence beyond the
// disposable container filesystem. SIGKILL is not a host-power-loss simulation.
func TestNamedVolumeConcurrency(t *testing.T) {
	if os.Getenv("JSON_STORAGE_VOLUME_TEST") != "1" {
		t.Skip("use tests/compose.volume.yaml")
	}
	root := os.Getenv("VOLUME_TEST_ROOT")
	if root == "" || root == "/" {
		t.Fatal("dedicated volume root required")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	phase := os.Getenv("VOLUME_TEST_PHASE")
	var report volumeReport
	var dir string
	if phase == "verify" {
		b, err := os.ReadFile(filepath.Join(root, "LATEST.json"))
		if err != nil || json.Unmarshal(b, &report) != nil {
			t.Fatal("missing completed run", err)
		}
		if filepath.Base(report.Run) != report.Run || !strings.HasPrefix(report.Run, "concurrency-") {
			t.Fatal("invalid run identity")
		}
		dir = filepath.Join(root, report.Run)
	} else if phase == "run" {
		var err error
		dir, err = os.MkdirTemp(root, "concurrency-")
		if err != nil {
			t.Fatal(err)
		}
		report = volumeReport{Run: filepath.Base(dir), Cycles: 3, Writers: 4, Readers: 4, RevisionsPerWriter: 120, CoordinatedIdleMS: 750}
		seedVolumeCatalog(t, dir)
	} else {
		t.Fatal("VOLUME_TEST_PHASE must be run or verify")
	}
	path := filepath.Join(dir, "catalog.duckdb")
	client := &http.Client{Timeout: 15 * time.Second}
	var proc *exec.Cmd
	var base string
	stop := func() {
		if proc != nil {
			_ = proc.Process.Kill()
			_ = proc.Wait()
			proc = nil
		}
	}
	t.Cleanup(stop)
	start := func() {
		t.Helper()
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		base = fmt.Sprintf("http://127.0.0.1:%d", port)
		proc = exec.Command(os.Getenv("TEST_APP_BINARY"))
		proc.Env = append(os.Environ(), fmt.Sprintf("APP_PORT=%d", port), "CATALOG_PATH="+path, "PLANNER_PROVIDER=disabled", "QUERY_READ_MODE=parquet", "OBJECT_STORE_ENDPOINT=", "EXPORT_DESTINATION="+filepath.Join(dir, "batches"), "CATALOG_REBUILD_ON_START=false", "CATALOG_RECLAMATION_ENABLED=true", "CATALOG_RECLAMATION_INTERVAL=500ms", "WRITE_FLUSH_MAX_AGE=500ms", "PAYLOAD_EVICTION_ENABLED=true", "OPTIMIZER_ENABLED=true", "OPTIMIZER_MIN_AGE=0", "OPTIMIZER_MIN_QUERIES=3", "OPTIMIZER_INTERVAL=500ms", "MAINTENANCE_ENABLED=true", "COMPACTION_INTERVAL=1s", "RECORD_HISTORY_RETENTION=0", "COMPACTION_MIN_BATCHES=2", "LOCAL_DISK_MIN_FREE_BYTES=536870912")
		proc.Stdout = os.Stdout
		proc.Stderr = os.Stderr
		if err = proc.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			r, e := client.Get(base + "/readyz")
			if e == nil {
				r.Body.Close()
				if r.StatusCode == 200 {
					return
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("app not ready")
	}
	var mu sync.Mutex
	var requestWindow sync.RWMutex
	var latencies []float64
	call := func(method, route string, body any, out any) error {
		requestWindow.RLock()
		defer requestWindow.RUnlock()
		b, e := json.Marshal(body)
		if e != nil {
			return e
		}
		req, e := http.NewRequest(method, base+route, bytes.NewReader(b))
		if e != nil {
			return e
		}
		req.Header.Set("Content-Type", "application/json")
		began := time.Now()
		resp, e := client.Do(req)
		if e != nil {
			return e
		}
		defer resp.Body.Close()
		b, e = io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		if e != nil {
			return e
		}
		mu.Lock()
		latencies = append(latencies, float64(time.Since(began).Microseconds())/1000)
		mu.Unlock()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("%s: HTTP %d %s", route, resp.StatusCode, b)
		}
		if out != nil {
			return json.Unmarshal(b, out)
		}
		return nil
	}
	check := func(revision int) {
		t.Helper()
		for worker := 0; worker < report.Writers; worker++ {
			var got records.Record
			if err := call("POST", "/v1/records/get", map[string]any{"tenant_id": fmt.Sprintf("writer-%d", worker), "record_id": "r"}, &got); err != nil {
				t.Fatal(err)
			}
			want, _ := records.CanonicalJSON(volumeWriterData(worker, revision))
			if got.Revision != int64(revision) || !bytes.Equal(got.Data, want) {
				t.Fatal("acknowledged write lost after restart", worker, got.Revision)
			}
			var replay records.Result
			if err := call("PUT", "/v1/records", volumeWriterRequest(worker, revision), &replay); err != nil || replay.Revision != int64(revision) || replay.PayloadHash != got.PayloadHash {
				t.Fatal("retry changed after restart", err, replay)
			}
		}
	}
	start()
	if phase == "verify" {
		check(report.RevisionsPerWriter)
		var anchor records.Record
		if err := call("POST", "/v1/records/get", map[string]any{"tenant_id": "anchor", "record_id": "0"}, &anchor); err != nil {
			t.Fatal(err)
		}
		want, _ := records.CanonicalJSON(json.RawMessage(volumeAnchor))
		if !bytes.Equal(anchor.Data, want) {
			t.Fatal("archived anchor lost in recreated container")
		}
		var sentinel records.Record
		if err := call("POST", "/v1/records/get", map[string]any{"tenant_id": "crash", "record_id": "last-ack"}, &sentinel); err != nil || sentinel.Revision != 1 {
			t.Fatal("last acknowledged write lost", err)
		}
		if string(sentinel.Data) != `{"committed":true}` {
			t.Fatal("last acknowledged payload changed")
		}
		if got := volumeGeneration(path); got != report.Generation {
			t.Fatal("recreated container changed generation", got)
		}
		report.RecreatedContainerVerified = true
		writeVolumeReport(t, root, dir, report)
		stop()
		return
	}
	var catalog records.Catalog
	if err := call("POST", "/v1/catalog/fields/search", map[string]any{"tenant_id": "anchor"}, &catalog); err != nil {
		t.Fatal(err)
	}
	fields := map[string]records.Field{}
	for _, f := range catalog.Fields {
		fields[f.Path] = f
	}
	for _, key := range []string{`$["exact"]`, `$["items"][*]["name"]`, `$["items"][*]["role"]`} {
		if fields[key].FieldID == "" {
			t.Fatal("missing inferred field", key)
		}
	}
	plans := []records.Plan{
		{PlanVersion: 1, TenantID: "anchor", Aggregate: &records.Aggregate{Op: "record_count"}},
		{PlanVersion: 1, TenantID: "anchor", Where: &records.Predicate{FieldID: fields[`$["exact"]`].FieldID, Op: "eq", Value: json.RawMessage("0.123456789123456781")}, Aggregate: &records.Aggregate{Op: "record_count"}},
		{PlanVersion: 1, TenantID: "anchor", Where: &records.Predicate{ArrayAny: &records.ArrayPredicate{ArrayFieldID: fields[`$["items"][*]["name"]`].ParentArrayID, Where: &records.Predicate{And: []*records.Predicate{
			{FieldID: fields[`$["items"][*]["name"]`].FieldID, Op: "eq", Value: json.RawMessage(`"A"`)},
			{FieldID: fields[`$["items"][*]["role"]`].FieldID, Op: "eq", Value: json.RawMessage(`"Admin"`)},
		}}}}, Aggregate: &records.Aggregate{Op: "record_count"}},
	}
	anchor, _ := records.CanonicalJSON(json.RawMessage(volumeAnchor))
	begin := time.Now()
	for cycle := 0; cycle < report.Cycles; cycle++ {
		windowDone := make(chan struct{})
		go func() {
			defer close(windowDone)
			if cycle == 0 {
				// Explicit pause between bursts: continuous queue saturation can
				// starve today's foreground-first background admission policy.
				time.Sleep(time.Second)
				requestWindow.Lock()
				time.Sleep(time.Duration(report.CoordinatedIdleMS) * time.Millisecond)
				requestWindow.Unlock()
			}
		}()
		var wg sync.WaitGroup
		failures := make(chan error, report.Writers+report.Readers)
		var active atomic.Int32
		active.Store(int32(report.Writers + report.Readers))
		var overlap atomic.Bool
		monitorDone := make(chan struct{})
		monitorStopped := make(chan struct{})
		go func() {
			defer close(monitorStopped)
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-monitorDone:
					return
				case <-tick.C:
					if cycle == 0 && active.Load() > 0 {
						if g := volumeGeneration(path); g != "" && g != "legacy" {
							overlap.Store(true)
						}
					}
				}
			}
		}()
		for worker := 0; worker < report.Writers; worker++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				defer active.Add(-1)
				for n := 1; n <= 40; n++ {
					revision := cycle*40 + n
					body := volumeWriterRequest(worker, revision)
					var first, replay records.Result
					if err := call("PUT", "/v1/records", body, &first); err != nil {
						failures <- err
						return
					}
					if first.Revision != int64(revision) {
						failures <- fmt.Errorf("unexpected write revision %d", first.Revision)
						return
					}
					if err := call("PUT", "/v1/records", body, &replay); err != nil {
						failures <- err
						return
					}
					if first != replay {
						failures <- fmt.Errorf("nonidentical retry result")
						return
					}
					var got records.Record
					if err := call("POST", "/v1/records/get", map[string]any{"tenant_id": fmt.Sprintf("writer-%d", worker), "record_id": "r"}, &got); err != nil {
						failures <- err
						return
					}
					want, _ := records.CanonicalJSON(volumeWriterData(worker, revision))
					if got.Revision != int64(revision) || !bytes.Equal(got.Data, want) {
						failures <- fmt.Errorf("read-your-write mismatch")
						return
					}
					time.Sleep(30 * time.Millisecond)
				}
			}(worker)
		}
		for reader := 0; reader < report.Readers; reader++ {
			wg.Add(1)
			go func(reader int) {
				defer wg.Done()
				defer active.Add(-1)
				for n := 0; n < 80; n++ {
					index := (reader + n) % len(plans)
					var result records.QueryResult
					if err := call("POST", "/v1/queries/execute", plans[index], &result); err != nil {
						failures <- err
						return
					}
					want := int64(32)
					if index == 2 {
						want = 0
					}
					if !result.Exact || result.Truncated || result.Count == nil || *result.Count != want {
						failures <- fmt.Errorf("incorrect exact query answer: %+v", result)
						return
					}
					var got records.Record
					if err := call("POST", "/v1/records/get", map[string]any{"tenant_id": "anchor", "record_id": "0"}, &got); err != nil {
						failures <- err
						return
					}
					if !bytes.Equal(got.Data, anchor) {
						failures <- fmt.Errorf("stable tenant changed under load")
						return
					}
					time.Sleep(30 * time.Millisecond)
				}
			}(reader)
		}
		wg.Wait()
		<-windowDone
		close(monitorDone)
		<-monitorStopped
		close(failures)
		for err := range failures {
			t.Fatal(err)
		}
		if overlap.Load() {
			report.SwitchDuringLoad = true
		}
		check((cycle + 1) * 40)
		if cycle < report.Cycles-1 {
			stop()
			start()
			check((cycle + 1) * 40)
		}
	}
	report.Generation = volumeGeneration(path)
	if report.Generation == "" || report.Generation == "legacy" || !report.SwitchDuringLoad {
		t.Fatal("did not observe automatic activation during concurrent workload", report.Generation)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("retired source still present", err)
	}
	var sentinel records.Result
	if err := call("PUT", "/v1/records", map[string]any{"tenant_id": "crash", "record_id": "last-ack", "idempotency_key": "last-ack", "data": json.RawMessage(`{"committed":true}`)}, &sentinel); err != nil || sentinel.Revision != 1 {
		t.Fatal("final acknowledgement failed", err)
	}
	sort.Float64s(latencies)
	report.Requests = len(latencies)
	report.P50MS = latencies[len(latencies)/2]
	report.P95MS = latencies[(len(latencies)-1)*95/100]
	report.MaxMS = latencies[len(latencies)-1]
	report.ElapsedSeconds = time.Since(begin).Seconds()
	writeVolumeReport(t, root, dir, report)
	// Kill with the selected DB open, then let a different container perform verify.
	stop()
}

func volumeWriterData(worker, revision int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"worker":%d,"sequence":%d,"exact":0.123456789123456781}`, worker, revision))
}
func volumeWriterRequest(worker, revision int) map[string]any {
	return map[string]any{"tenant_id": fmt.Sprintf("writer-%d", worker), "record_id": "r", "idempotency_key": fmt.Sprintf("write-%d", revision), "data": volumeWriterData(worker, revision)}
}
func volumeGeneration(path string) string {
	b, err := os.ReadFile(filepath.Join(path+".generations", "CURRENT"))
	if err != nil {
		return ""
	}
	var s struct {
		Generation string `json:"generation"`
	}
	if json.Unmarshal(b, &s) != nil {
		return ""
	}
	return s.Generation
}

func seedVolumeCatalog(t *testing.T, dir string) {
	t.Helper()
	path := filepath.Join(dir, "catalog.duckdb")
	s, err := records.OpenWithOptions(context.Background(), path, records.OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	var inputs []records.Input
	for n := 0; n < 32; n++ {
		inputs = append(inputs, records.Input{RecordID: fmt.Sprint(n), Data: json.RawMessage(volumeAnchor)})
	}
	if _, err = s.Write(context.Background(), "anchor", inputs, false, "anchors"); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if _, err = s.Flush(context.Background(), records.ExportConfig{Destination: filepath.Join(dir, "batches"), MaxRows: 1000, MaxBytes: 64 << 20}); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err = s.EvictPublished(context.Background()); err != nil {
		s.Close()
		t.Fatal(err)
	}
	s.Close()
	db, err := sql.Open("duckdb", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE padding AS SELECT sha256(i::VARCHAR) v FROM range(500000) t(i); CHECKPOINT; CREATE TABLE tail_anchor AS SELECT sha256(i::VARCHAR) v FROM range(500000,510000) t(i); CHECKPOINT; DROP TABLE padding; CHECKPOINT;`)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
}

func writeVolumeReport(t *testing.T, root, dir string, report volumeReport) {
	t.Helper()
	b, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(dir, "report.json"), filepath.Join(root, "LATEST.json")} {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(b); err != nil {
			f.Close()
			t.Fatal(err)
		}
		if err = f.Sync(); err != nil {
			f.Close()
			t.Fatal(err)
		}
		f.Close()
	}
	t.Log("VOLUME_CONCURRENCY " + string(b))
}
