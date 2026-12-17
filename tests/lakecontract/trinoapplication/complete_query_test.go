package trinoapplication

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

func TestCompleteQueryPhysicalAccessScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_PHYSICAL_ACCESS_NAMESPACE", "TestCompleteQueryPhysicalAccess", 4*time.Minute, "200s", true)
}

func TestCompleteQueryHashAccessScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_HASH_ACCESS_NAMESPACE", "TestCompleteQueryHashAccess", 8*time.Minute, "450s", true)
}

func TestCompleteQueryHashRetentionScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_HASH_RETENTION_NAMESPACE", "TestCompleteQueryHashRetention", 3*time.Minute, "170s", false)
}

func TestSelectedFileLayoutScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_LAYOUT_MATRIX", "TestSelectedFileLayoutMatrix", 5*time.Minute, "260s", false)
}

func TestCompleteQueryLayoutAccessScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_LAYOUT_ACCESS_NAMESPACE", "TestCompleteQueryLayoutAccess", 8*time.Minute, "450s", true)
}

func TestCompleteQueryStorageServiceScreen(t *testing.T) {
	completeQueryAccessScreen(t, "QUERY_STORAGE_SERVICE_TEST", "TestCompleteQueryStorageService", 2*time.Minute, "100s", false)
}

func completeQueryAccessScreen(t *testing.T, namespaceEnv, test string, budget time.Duration, testTimeout string, performance bool) {
	t.Helper()
	ns := os.Getenv(namespaceEnv)
	if ns == "" {
		t.Skip("explicit physical access prerequisite")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local accounting required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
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
	capacitymetrics.ObserveFor(t, budget)
	cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec", "-e", "GOMAXPROCS=3", "-e", namespaceEnv+"="+ns, "-e", "QUERY_PHYSICAL_ACCESS_RESUME="+os.Getenv("QUERY_PHYSICAL_ACCESS_RESUME"), "json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test", "-test.run=^"+test+"$", "-test.v", "-test.count=1", "-test.timeout="+testTimeout)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(pipe)
	scanner.Buffer(make([]byte, 65536), 2<<20)
	current, historical := false, false
	layoutArms := map[string]bool{}
	storageArms := map[string]bool{}
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		current = current || strings.Contains(line, "physical_access_prerequisite PASS")
		historical = historical || strings.Contains(line, "physical_access_old_cut PASS")
		if test == "TestCompleteQueryStorageService" {
			if at := strings.Index(line, "complete_cost_query "); at >= 0 {
				var r struct {
					Mode, Kind      string
					Exact, Complete bool
					Seconds         float64
					Accounting      bool `json:"accounting_complete"`
				}
				if err := json.Unmarshal([]byte(line[at+len("complete_cost_query "):]), &r); err != nil || !r.Exact || !r.Complete || !r.Accounting || r.Seconds <= 0 || r.Seconds >= 20 {
					t.Error("invalid storage-service answer", line, err)
				}
				key := r.Mode + "/" + r.Kind
				if storageArms[key] {
					t.Error("duplicate storage-service arm", key)
				}
				storageArms[key] = true
			}
		}
		if at := strings.Index(line, "layout_matrix_query "); at >= 0 {
			var r struct {
				Rows, Selected int
				Spread, Exact  bool
				Seconds        float64
				Accounting     bool `json:"accounting_complete"`
				Group          int  `json:"group_size"`
			}
			if err := json.Unmarshal([]byte(line[at+len("layout_matrix_query "):]), &r); err != nil || !r.Exact || !r.Accounting || r.Rows < 256 || r.Seconds <= 0 || r.Seconds >= 20 || (r.Group != 0 && r.Group != 2048 && r.Group != 8192) || (r.Selected != 1 && r.Selected != 5 && r.Selected != 16 && r.Selected != 256) {
				t.Error("invalid layout measurement", line, err)
			}
			key := fmt.Sprintf("%d/%d/%d/%t", r.Rows, r.Group, r.Selected, r.Spread)
			if layoutArms[key] {
				t.Error("duplicate layout measurement", key)
			}
			layoutArms[key] = true
		}
	}
	if err := scanner.Err(); err != nil {
		t.Error(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal("physical access prerequisite failed", err)
	}
	if test == "TestSelectedFileLayoutMatrix" {
		if len(layoutArms) != 72 {
			t.Fatal("incomplete layout matrix", len(layoutArms))
		}
		return
	}
	if test == "TestCompleteQueryStorageService" {
		if len(storageArms) != 2 || !storageArms["native/groups"] || !storageArms["compiled/field_selective"] {
			t.Fatal("missing storage-service answers", storageArms)
		}
		return
	}
	if performance && !current || !historical {
		t.Fatal("missing new/retained exact answers")
	}
}

// This prerequisite exercises ordinary publication/coverage/admission on the
// smallest frozen corpus. It is not the 108-arm performance comparison.
func TestCompleteQueryPublicationScreen(t *testing.T) {
	if os.Getenv("QUERY_COMPLETE_PUBLICATION_TEST") != "1" {
		t.Skip("explicit protected publication qualification")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local accounting required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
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
	capacitymetrics.ObserveFor(t, 6*time.Minute)
	cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec",
		"-e", "GOMAXPROCS=3", "-e", "QUERY_COMPLETE_PUBLICATION_TEST=1",
		"-e", "QUERY_COMPLETE_PUBLICATION_RESUME="+os.Getenv("QUERY_COMPLETE_PUBLICATION_RESUME"),
		"json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test",
		"-test.run=^TestCompleteQueryPublication$", "-test.v", "-test.count=1", "-test.timeout=320s")
	wire, err := cmd.CombinedOutput()
	t.Log(string(wire))
	if err != nil {
		t.Fatal("publication prerequisite failed", err)
	}
	seen := map[string]bool{}
	for _, line := range strings.Split(string(wire), "\n") {
		at := strings.Index(line, "complete_query_publication ")
		if at < 0 {
			continue
		}
		var r struct {
			Engine, Kind    string
			Exact, Complete bool
			Accounting      bool `json:"accounting_complete"`
			Seconds         float64
		}
		if err := json.Unmarshal([]byte(line[at+len("complete_query_publication "):]), &r); err != nil || !r.Exact || !r.Complete || !r.Accounting || r.Seconds <= 0 || r.Seconds >= 20 {
			t.Fatal("incomplete query evidence", line, err)
		}
		key := r.Engine + ":" + r.Kind
		if seen[key] || (r.Engine != "duckdb" && r.Engine != "trino") || (r.Kind != "sum" && r.Kind != "groups" && r.Kind != "field_selective") {
			t.Fatal("invalid arm", key)
		}
		seen[key] = true
	}
	if len(seen) != 6 {
		t.Fatal("missing six complete reader arms", len(seen))
	}
}
