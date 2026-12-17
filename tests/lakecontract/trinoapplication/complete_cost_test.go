package trinoapplication

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/testutil/querywork"
	"jsonstorage/tests/capacitymetrics"
)

type completeCostMeasurement struct {
	Engine, Mode, Kind, Proof string
	Copies, Files, Repetition int
	Seconds                   float64
	Exact, Complete           bool
	Accounting                bool  `json:"accounting_complete"`
	HTTPBytes                 int64 `json:"http_bytes"`
	TrinoBytes                int64 `json:"trino_physical_bytes"`
}

func validateCompleteCost(ms []completeCostMeasurement, expected int) error {
	if len(ms) != expected {
		return fmt.Errorf("require %d arms, got %d", expected, len(ms))
	}
	seen := map[string]bool{}
	proofs := map[int]string{}
	for _, r := range ms {
		key := fmt.Sprintf("%d/%s/%s/%s/%d", r.Copies, r.Engine, r.Mode, r.Kind, r.Repetition)
		if seen[key] || (r.Copies != 8192 && r.Copies != 32768 && r.Copies != 131072) || (r.Engine != "duckdb" && r.Engine != "trino") || (r.Mode != "native" && r.Mode != "compiled") || (r.Kind != "sum" && r.Kind != "groups" && r.Kind != "field_selective") || r.Repetition < 0 || r.Repetition > 2 || !r.Exact || !r.Complete || !r.Accounting || r.Seconds <= 0 || r.Seconds >= 20 || r.Files < 1 || r.Proof == "" || r.HTTPBytes < 0 || r.TrinoBytes < 0 {
			return fmt.Errorf("invalid/duplicate measurement %s", key)
		}
		seen[key] = true
		if p := proofs[r.Copies]; p != "" && p != r.Proof {
			return fmt.Errorf("different paired files %d", r.Copies)
		}
		proofs[r.Copies] = r.Proof
	}
	return nil
}

func gradeCompleteCost(ms []completeCostMeasurement) error {
	if err := validateCompleteCost(ms, 108); err != nil {
		return err
	}
	median := func(engine, mode, kind string, copies int, metric string) float64 {
		var vs []float64
		for _, r := range ms {
			if r.Engine != engine || r.Mode != mode || r.Kind != kind || r.Copies != copies {
				continue
			}
			v := r.Seconds
			if metric == "http" {
				v = float64(r.HTTPBytes)
			}
			if metric == "trino" {
				v = float64(r.TrinoBytes)
			}
			vs = append(vs, v)
		}
		sort.Float64s(vs)
		return vs[1]
	}
	for _, engine := range []string{"duckdb", "trino"} {
		for _, kind := range []string{"sum", "groups", "field_selective"} {
			native := median(engine, "native", kind, 131072, "time")
			compiled := median(engine, "compiled", kind, 131072, "time")
			if compiled > 2*native+0.5 {
				return fmt.Errorf("%s/%s compiled median %.6f > 2*%.6f+0.5", engine, kind, compiled, native)
			}
		}
		small := median(engine, "compiled", "field_selective", 8192, "time")
		large := median(engine, "compiled", "field_selective", 131072, "time")
		if large > 3*small+0.5 {
			return fmt.Errorf("%s selective latency %.6f > 3*%.6f+0.5", engine, large, small)
		}
		metrics := []string{"http"}
		if engine == "trino" {
			metrics = append(metrics, "trino")
		}
		// Trino connector input and DuckDB lookup HTTP are different units:
		// bound them independently, never add them into a misleading total.
		for _, metric := range metrics {
			small := median(engine, "compiled", "field_selective", 8192, metric)
			large := median(engine, "compiled", "field_selective", 131072, metric)
			if small <= 0 || large > 4*small {
				return fmt.Errorf("%s selective %s bytes %.0f > 4*%.0f (or missing positive baseline)", engine, metric, large, small)
			}
		}
	}
	return nil
}

// Read previous evidence without changing its failed-run decision or costs.
// Only a complete 72-arm prefix can be combined with the missing final rung.
func completeCostCheckpoint(wire []byte) ([]completeCostMeasurement, string, error) {
	var evidence struct {
		Sources      json.RawMessage           `json:"retained_sources"`
		Measurements []completeCostMeasurement `json:"measurements"`
	}
	if err := json.Unmarshal(wire, &evidence); err != nil {
		return nil, "", err
	}
	rungs, err := querywork.CompleteCostCheckpoint(evidence.Sources)
	if err != nil {
		return nil, "", err
	}
	if err = validateCompleteCost(evidence.Measurements, 72); err != nil {
		return nil, "", err
	}
	for _, m := range evidence.Measurements {
		matched := false
		for _, r := range rungs[:2] {
			matched = matched || m.Copies == int(r.Copies) && m.Proof == r.Proof
		}
		if !matched {
			return nil, "", fmt.Errorf("measurement outside completed checkpoint")
		}
	}
	config, err := json.Marshal(rungs)
	return evidence.Measurements, string(config), err
}

func TestCompleteCostCheckpointEvidence(t *testing.T) {
	wire, err := os.ReadFile("../join-constraint-2026-11-12.json")
	if err != nil {
		t.Fatal(err)
	}
	ms, config, err := completeCostCheckpoint(wire)
	if err != nil || len(ms) != 72 || config == "" {
		t.Fatal("retained evidence", err)
	}
	for _, change := range []func([]completeCostMeasurement){
		func(m []completeCostMeasurement) { m[0] = m[1] },
		func(m []completeCostMeasurement) { m[0].Proof = "different" },
		func(m []completeCostMeasurement) { m[0].Copies = 131072 },
		func(m []completeCostMeasurement) { m[0].Exact = false },
		func(m []completeCostMeasurement) { m[0].Accounting = false },
	} {
		copyOf := append([]completeCostMeasurement(nil), ms...)
		change(copyOf)
		bad, _ := json.Marshal(map[string]any{"retained_sources": json.RawMessage(config), "measurements": copyOf})
		if _, _, err := completeCostCheckpoint(bad); err == nil {
			t.Fatal("accepted invalid prior measurements")
		}
	}
	for _, size := range []int{0, 71} {
		bad, _ := json.Marshal(map[string]any{"retained_sources": json.RawMessage(config), "measurements": ms[:size]})
		if _, _, err := completeCostCheckpoint(bad); err == nil {
			t.Fatal("accepted missing prior measurements")
		}
	}
}

func TestCompleteCostGrader(t *testing.T) {
	var ms []completeCostMeasurement
	for _, copies := range []int{8192, 32768, 131072} {
		for _, engine := range []string{"duckdb", "trino"} {
			for _, mode := range []string{"native", "compiled"} {
				for _, kind := range []string{"sum", "groups", "field_selective"} {
					for rep := 0; rep < 3; rep++ {
						ms = append(ms, completeCostMeasurement{Engine: engine, Mode: mode, Kind: kind, Proof: fmt.Sprint(copies), Copies: copies, Files: 48, Repetition: rep, Seconds: 1, Exact: true, Complete: true, Accounting: true, HTTPBytes: 100, TrinoBytes: 100})
					}
				}
			}
		}
	}
	if err := gradeCompleteCost(ms); err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range []func([]completeCostMeasurement){
		func(m []completeCostMeasurement) { m[0].Exact = false },
		func(m []completeCostMeasurement) { m[0].Proof = "different" },
		func(m []completeCostMeasurement) { m[0].Accounting = false },
		func(m []completeCostMeasurement) { m[0] = m[1] },
		func(m []completeCostMeasurement) {
			for i := range m {
				if m[i].Copies == 131072 && m[i].Mode == "compiled" {
					m[i].Seconds = 4
				}
			}
		},
		func(m []completeCostMeasurement) {
			for i := range m {
				if m[i].Copies == 131072 {
					m[i].HTTPBytes = 401
				}
			}
		},
		func(m []completeCostMeasurement) {
			for i := range m {
				if m[i].Copies == 131072 {
					m[i].TrinoBytes = 401
				}
			}
		},
	} {
		copyOf := append([]completeCostMeasurement(nil), ms...)
		corrupt(copyOf)
		if gradeCompleteCost(copyOf) == nil {
			t.Fatal("accepted invalid evidence")
		}
	}
	if gradeCompleteCost(ms[:107]) == nil {
		t.Fatal("accepted missing arm")
	}
}

func TestCompleteQueryCostScreen(t *testing.T) {
	if os.Getenv("QUERY_COMPLETE_COST_TEST") != "1" {
		t.Skip("explicit complete candidate comparison")
	}
	runCompleteCostScreen(t, false)
}

func TestCompleteQueryAccessCandidateScreen(t *testing.T) {
	if os.Getenv("QUERY_ACCESS_CANDIDATE_TEST") != "1" {
		t.Skip("explicit joint-access prerequisite")
	}
	runCompleteCostScreen(t, true)
}

func runCompleteCostScreen(t *testing.T, accessCandidate bool) {
	t.Helper()
	if os.Getenv("QUERY_COMPLETE_COST_LAYOUT") != "" {
		t.Fatal("retired layout-specific switch; use QUERY_COMPLETE_COST_REPUBLISH=1 with the current physical policy")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local accounting required")
	}
	var measurements []completeCostMeasurement
	var checkpoint string
	if accessCandidate && (os.Getenv("QUERY_COMPLETE_COST_PRIOR_EVIDENCE") != "" || os.Getenv("QUERY_COMPLETE_COST_RESUME") != "" || os.Getenv("QUERY_COMPLETE_COST_REPUBLISH") != "") {
		t.Fatal("prerequisite cannot merge or resume prior comparison")
	}
	if path := os.Getenv("QUERY_COMPLETE_COST_PRIOR_EVIDENCE"); path != "" {
		if os.Getenv("QUERY_COMPLETE_COST_RESUME") != "" || os.Getenv("QUERY_COMPLETE_COST_REPUBLISH") != "" {
			t.Fatal("conflicting resume modes")
		}
		wire, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		measurements, checkpoint, err = completeCostCheckpoint(wire)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("complete_cost_continuation prior_evidence=%s reused_arms=%d prior_failure_and_costs_retained=true", path, len(measurements))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 13*time.Minute)
	defer cancel()
	for _, c := range []struct {
		name     string
		cpu, ram int64
	}{{"collections-trino-1", 3e9, 6 << 30}, {"trino-1", 1e9, 2 << 30}, {"trino-worker-1", 1e9, 2 << 30}, {"trino-worker-2", 1e9, 2 << 30}} {
		b, err := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", "json-storage-count-stream-test-"+c.name).Output()
		if err != nil || strings.TrimSpace(string(b)) != fmt.Sprintf("%d %d", c.cpu, c.ram) {
			t.Fatal("wrong engine envelope", c.name, string(b), err)
		}
	}
	stopClock := observePreparedCostClock(t)
	defer stopClock()
	capacitymetrics.ObserveFor(t, 13*time.Minute)
	testName, flag, timeout := "TestCompleteQueryCost", "QUERY_COMPLETE_COST_TEST=1", "730s"
	if accessCandidate {
		testName, flag, timeout = "TestCompleteQueryAccessCandidate", "QUERY_ACCESS_CANDIDATE_TEST=1", "370s"
	}
	cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec", "-e", "GOMAXPROCS=3", "-e", flag, "-e", "QUERY_COMPLETE_COST_REPUBLISH="+os.Getenv("QUERY_COMPLETE_COST_REPUBLISH"), "-e", "QUERY_COMPLETE_COST_RESUME="+os.Getenv("QUERY_COMPLETE_COST_RESUME"), "-e", "QUERY_COMPLETE_COST_CHECKPOINT="+checkpoint, "json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test", "-test.run=^"+testName+"$", "-test.v", "-test.count=1", "-test.timeout="+timeout)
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
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		if at := strings.Index(line, "complete_cost_query "); at >= 0 {
			var m completeCostMeasurement
			if err = json.Unmarshal([]byte(line[at+len("complete_cost_query "):]), &m); err != nil {
				t.Error(err)
			} else {
				measurements = append(measurements, m)
			}
		}
	}
	if err = scanner.Err(); err != nil {
		t.Error(err)
	}
	if err = cmd.Wait(); err != nil {
		t.Error("complete candidate stopped", err)
	}
	for _, m := range measurements {
		b, _ := json.Marshal(m)
		t.Logf("complete_cost_summary %s", b)
	}
	grade := gradeCompleteCost
	if accessCandidate {
		grade = gradeAccessCandidate
	}
	if err = grade(measurements); err != nil {
		t.Fatal("complete comparison rejected", err)
	}
}

func gradeAccessCandidate(ms []completeCostMeasurement) error {
	if err := validateCompleteCost(ms, 12); err != nil {
		return err
	}
	for _, engine := range []string{"duckdb", "trino"} {
		bySize := map[int]completeCostMeasurement{}
		for _, copies := range []int{8192, 131072} {
			for _, arm := range []struct{ mode, kind string }{{"native", "groups"}, {"compiled", "groups"}, {"compiled", "field_selective"}} {
				found := false
				for _, m := range ms {
					if m.Copies == copies && m.Engine == engine && m.Mode == arm.mode && m.Kind == arm.kind && m.Repetition == 0 {
						found = true
						if m.Kind == "field_selective" {
							bySize[copies] = m
						}
					}
				}
				if !found {
					return fmt.Errorf("missing prerequisite arm %s/%d/%s/%s", engine, copies, arm.mode, arm.kind)
				}
			}
		}
		small, large := bySize[8192], bySize[131072]
		if small.HTTPBytes <= 0 || large.HTTPBytes > 4*small.HTTPBytes || large.Seconds > 3*small.Seconds+0.5 {
			return fmt.Errorf("%s prerequisite growth exceeds original bounds: small=%+v large=%+v", engine, small, large)
		}
		if engine == "trino" && (small.TrinoBytes <= 0 || large.TrinoBytes > 4*small.TrinoBytes) {
			return fmt.Errorf("Trino prerequisite input growth exceeds 4x: %d -> %d", small.TrinoBytes, large.TrinoBytes)
		}
	}
	return nil
}

func TestAccessCandidateGrader(t *testing.T) {
	var ms []completeCostMeasurement
	for _, size := range []int{8192, 131072} {
		for _, engine := range []string{"duckdb", "trino"} {
			for _, arm := range []struct{ mode, kind string }{{"native", "groups"}, {"compiled", "groups"}, {"compiled", "field_selective"}} {
				ms = append(ms, completeCostMeasurement{Copies: size, Engine: engine, Mode: arm.mode, Kind: arm.kind, Files: 48, Proof: fmt.Sprint(size), Seconds: 1, Exact: true, Complete: true, Accounting: true, HTTPBytes: 100, TrinoBytes: 100})
			}
		}
	}
	if err := gradeAccessCandidate(ms); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func([]completeCostMeasurement){
		func(m []completeCostMeasurement) { m[0] = m[1] },
		func(m []completeCostMeasurement) { m[0].Copies = 32768 },
		func(m []completeCostMeasurement) { m[0].Kind = "sum" },
		func(m []completeCostMeasurement) { m[0].Exact = false },
		func(m []completeCostMeasurement) { m[0].Proof = "other" },
		func(m []completeCostMeasurement) { m[8].HTTPBytes = 401 },
		func(m []completeCostMeasurement) { m[11].TrinoBytes = 401 },
		func(m []completeCostMeasurement) { m[8].Seconds = 4 },
	} {
		copy := append([]completeCostMeasurement{}, ms...)
		mutate(copy)
		if gradeAccessCandidate(copy) == nil {
			t.Fatal("accepted invalid prerequisite", copy)
		}
	}
	if gradeAccessCandidate(ms[:11]) == nil {
		t.Fatal("accepted missing arm")
	}
}
