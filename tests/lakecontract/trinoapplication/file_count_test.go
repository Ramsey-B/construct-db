package trinoapplication

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

// No service resize/restart, cache flush, retry or larger diagnostic timeout.
// /tmp/query-file-count.test is copied from the current offline decision image.
func TestPreparedFileCountScreen(t *testing.T) {
	runPreparedCostScreen(t, "file_count", "QUERY_FILE_COUNT_TEST", "TestPreparedFileCount")
}

func TestPreparedByteVolumeScreen(t *testing.T) {
	runPreparedCostScreen(t, "byte_volume", "QUERY_BYTE_VOLUME_TEST", "TestPreparedByteVolume")
}

func TestPreparedIntegrityRetainedScreen(t *testing.T) {
	runPreparedCostScreen(t, "integrity_cost", "QUERY_INTEGRITY_RETAINED_TEST", "TestPreparedIntegrityRetained")
}

func TestNativeSQLRetainedScreen(t *testing.T) {
	runPreparedCostScreen(t, "native_sql", "QUERY_NATIVE_SQL_TEST", "TestNativeSQLRetained")
}

func TestPublishedCostRetainedScreen(t *testing.T) {
	runPreparedCostScreen(t, "published_cost", "QUERY_PUBLISHED_COST_TEST", "TestPublishedCostRetained")
}

func runPreparedCostScreen(t *testing.T, metric, enabled, child string) {
	t.Helper()
	if os.Getenv(enabled) != "1" {
		t.Skip("explicit fixed-resource prepared cost screen")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed-resource accounting required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 13*time.Minute)
	defer cancel()
	stopClock := observePreparedCostClock(t)
	defer stopClock()
	for _, c := range []struct {
		name     string
		cpu, ram int64
	}{{"collections-trino-1", 3e9, 6 << 30}, {"trino-1", 1e9, 2 << 30}, {"trino-worker-1", 1e9, 2 << 30}, {"trino-worker-2", 1e9, 2 << 30}} {
		b, err := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", "json-storage-count-stream-test-"+c.name).Output()
		if err != nil || strings.TrimSpace(string(b)) != fmt.Sprintf("%d %d", c.cpu, c.ram) {
			t.Fatal("wrong engine envelope", c.name, string(b), err)
		}
	}
	capacitymetrics.ObserveFor(t, 13*time.Minute)
	args := []string{"--context", "colima-json-capacity", "exec", "-e", "GOMAXPROCS=3", "-e", enabled + "=1", "-e", "TRINO_SUMMARY_TEST_CATALOG=http://catalog:8181", "-e", "TRINO_SUMMARY_TEST_OBJECTS=http://objects:9000"}
	if metric == "integrity_cost" || metric == "native_sql" || metric == "published_cost" {
		// Forward only this non-secret fixture selector; the child validates it.
		args = append(args, "-e", "QUERY_INTEGRITY_RETAINED_SCHEMA="+os.Getenv("QUERY_INTEGRITY_RETAINED_SCHEMA"))
	}
	args = append(args, "json-storage-count-stream-test-collections-trino-1", "/tmp/query-file-count.test", "-test.run=^"+child+"$", "-test.v", "-test.timeout=730s")
	cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", args...)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(pipe)
	scanner.Buffer(make([]byte, 65536), 2<<20)
	seen := map[string]bool{}
	proofs := map[int]string{}
	// Repeat compact measurements at the end so verbose per-statement profiles
	// cannot hide the timing ledger in a bounded terminal-output collector.
	type measurement struct {
		Mode        string         `json:"mode"`
		Engine      string         `json:"engine"`
		Kind        string         `json:"kind"`
		Proof       string         `json:"proof"`
		Files       int            `json:"files"`
		Copies      int            `json:"copies"`
		Repetition  int            `json:"repetition"`
		Seconds     float64        `json:"seconds"`
		Exact       bool           `json:"exact"`
		Diagnostics map[string]any `json:"diagnostics,omitempty"`
	}
	var measurements []measurement
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		marker := metric + "_query "
		mode := "compiled"
		if metric == "published_cost" && strings.Contains(line, "native_sql_query ") {
			marker, mode = "native_sql_query ", "native"
		}
		if i := strings.Index(line, marker); i >= 0 {
			var r measurement
			err := json.Unmarshal([]byte(line[i+len(marker):]), &r)
			r.Mode = mode
			validRung := r.Copies == 32768 && (r.Files == 48 || r.Files == 192 || r.Files == 768)
			rung := r.Files
			if metric == "byte_volume" || metric == "native_sql" || metric == "published_cost" {
				validRung = r.Files == 48 && (r.Copies == 8192 || r.Copies == 32768 || r.Copies == 131072)
				rung = r.Copies
			}
			if metric == "integrity_cost" {
				validRung = r.Files == 48 && (r.Copies == 32768 || r.Copies == 131072)
				rung = r.Copies
			}
			validKind := r.Kind == "sum" || r.Kind == "groups" || (metric == "native_sql" && r.Kind == "selective") || (metric == "published_cost" && r.Kind == "field_selective")
			if err != nil || !r.Exact || r.Proof == "" || r.Seconds >= 20 || r.Seconds <= 0 || !validRung || (r.Engine != "duckdb" && r.Engine != "trino") || !validKind || r.Repetition < 0 || r.Repetition > 2 {
				t.Error("invalid exact query report", line)
				continue
			}
			key := mode + ":" + r.Engine + ":" + r.Kind + ":" + strconv.Itoa(rung) + ":" + strconv.Itoa(r.Repetition)
			if seen[key] {
				t.Error("duplicate arm", key)
			}
			seen[key] = true
			if p := proofs[rung]; p != "" && p != r.Proof {
				t.Error("different immutable files across engine arms")
			}
			proofs[rung] = r.Proof
			measurements = append(measurements, r)
		}
	}
	if err = scanner.Err(); err != nil {
		t.Error(err)
	}
	if err = cmd.Wait(); err != nil {
		t.Error(metric+" child failed", err)
	}
	wantArms := 36
	if metric == "integrity_cost" {
		wantArms = 24
	}
	if metric == "native_sql" {
		wantArms = 54
	}
	if metric == "published_cost" {
		wantArms = 108
	}
	if len(seen) != wantArms {
		t.Errorf("got %d exact arms; require %d", len(seen), wantArms)
	}
	if metric == "published_cost" && len(seen) == wantArms {
		median := func(engine, mode, kind string, copies int, bytes bool) float64 {
			var values []float64
			for _, r := range measurements {
				if r.Engine != engine || r.Mode != mode || r.Kind != kind || r.Copies != copies {
					continue
				}
				value := r.Seconds
				if bytes {
					var ok bool
					if engine == "trino" {
						value, ok = r.Diagnostics["physical_input_bytes"].(float64)
					} else if profile, found := r.Diagnostics["matching_profile"].(map[string]any); found {
						value, ok = profile["total_bytes_read"].(float64)
					}
					if !ok || value <= 0 {
						t.Error("missing positive physical bytes", r.Engine, r.Copies)
						return math.Inf(1)
					}
				}
				values = append(values, value)
			}
			if len(values) != 3 {
				t.Error("missing repetitions")
				return math.Inf(1)
			}
			sort.Float64s(values)
			return values[1]
		}
		for _, engine := range []string{"duckdb", "trino"} {
			for _, kind := range []string{"sum", "groups", "field_selective"} {
				compiled, native := median(engine, "compiled", kind, 131072, false), median(engine, "native", kind, 131072, false)
				t.Logf("published_cost_target engine=%s kind=%s compiled_seconds=%.6f native_seconds=%.6f limit_seconds=%.6f", engine, kind, compiled, native, 2*native+0.5)
				if compiled > 2*native+0.5 {
					t.Errorf("compiled/native target failed: %s %s", engine, kind)
				}
			}
			small, large := median(engine, "compiled", "field_selective", 8192, false), median(engine, "compiled", "field_selective", 131072, false)
			smallBytes, largeBytes := median(engine, "compiled", "field_selective", 8192, true), median(engine, "compiled", "field_selective", 131072, true)
			t.Logf("published_cost_growth engine=%s small_seconds=%.6f large_seconds=%.6f small_bytes=%.0f large_bytes=%.0f byte_ratio=%.6f", engine, small, large, smallBytes, largeBytes, largeBytes/smallBytes)
			if large > 3*small+0.5 || largeBytes > 4*smallBytes {
				t.Errorf("fixed-selection growth target failed: %s", engine)
			}
		}
	}
	ledger, err := json.Marshal(measurements)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s_measurements %s", metric, ledger)
}

// A local VM/host suspend or clock step can make Trino abandon a query while
// Go's monotonic timeout records almost no elapsed time. Such a run cannot be
// counted as latency evidence. This observes clocks; it never adjusts deadlines.
func observePreparedCostClock(t *testing.T) func() {
	t.Helper()
	started := time.Now()
	stop, done := make(chan struct{}), make(chan float64, 1)
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		maximum := 0.0
		observe := func() {
			now := time.Now()
			drift := math.Abs(float64(now.UnixNano()-started.UnixNano())/1e9 - now.Sub(started).Seconds())
			maximum = math.Max(maximum, drift)
		}
		for {
			select {
			case <-tick.C:
				observe()
			case <-stop:
				observe()
				done <- maximum
				return
			}
		}
	}()
	return func() {
		close(stop)
		drift := <-done
		t.Logf("prepared_cost_clock max_wall_monotonic_drift_seconds=%.6f", drift)
		if drift > 1 {
			t.Errorf("invalid timing evidence: wall/monotonic clock discontinuity %.6fs", drift)
		}
	}
}
