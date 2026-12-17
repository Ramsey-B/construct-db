package trinoapplication

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

// Separate accounting per frozen corpus rung, including provisioning, raw
// regeneration/identity verification, profiling, extraction, publication,
// maintenance, retained versions and verification. Not the query comparison.
func TestRetainedIndexCostScreen(t *testing.T) {
	if os.Getenv("QUERY_INDEX_COST_TEST") != "1" {
		t.Skip("explicit finite index cost ledger")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local accounting required")
	}
	for _, copies := range []int{8192, 32768, 131072} {
		if !t.Run(fmt.Sprintf("r%d", copies), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
			defer cancel()
			space, err := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec", "json-storage-count-stream-test-collections-trino-1", "df", "-Pk", "/tmp").Output()
			lines := strings.Split(strings.TrimSpace(string(space)), "\n")
			if err != nil || len(lines) != 2 {
				t.Fatal("scratch capacity unavailable", err)
			}
			fields := strings.Fields(lines[1])
			if len(fields) != 6 {
				t.Fatal("scratch capacity invalid")
			}
			availableKiB, err := strconv.ParseInt(fields[3], 10, 64)
			if err != nil || availableKiB < 3<<20 {
				t.Fatal("require at least 3GiB free local disk before index rung", availableKiB, err)
			}
			t.Logf("index_cost_disk_preflight available_kib=%d", availableKiB)
			for _, c := range []struct {
				name     string
				cpu, ram int64
			}{
				{"collections-trino-1", 3e9, 6 << 30}, {"trino-1", 1e9, 2 << 30},
				{"trino-worker-1", 1e9, 2 << 30}, {"trino-worker-2", 1e9, 2 << 30},
			} {
				b, err := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", "json-storage-count-stream-test-"+c.name).Output()
				if err != nil || strings.TrimSpace(string(b)) != fmt.Sprintf("%d %d", c.cpu, c.ram) {
					t.Fatal("wrong fixed envelope", c.name, err)
				}
			}
			capacitymetrics.ObserveFor(t, 6*time.Minute)
			cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec",
				"-e", "GOMAXPROCS=3", "-e", "QUERY_INDEX_COST_TEST=1",
				"-e", fmt.Sprintf("QUERY_INDEX_COST_COPIES=%d", copies),
				"-e", "QUERY_INTEGRITY_RETAINED_SCHEMA=byte_volume_1794337315590001982",
				"json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test",
				"-test.run=^TestRetainedIndexCost$", "-test.v", "-test.count=1", "-test.timeout=320s")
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
			completed, sources, publications, inventories := 0, 0, 0, 0
			maintenanceReports, maintenanceTimings := 0, 0
			for scanner.Scan() {
				line := scanner.Text()
				t.Log(line)
				if strings.Contains(line, "index_cost_source ") {
					sources++
				}
				if strings.Contains(line, "index_cost_publish ") {
					publications++
				}
				if strings.Contains(line, "index_cost_inventory ") {
					inventories++
				}
				if strings.Contains(line, "index_cost_maintenance ") {
					maintenanceReports++
				}
				if strings.Contains(line, "index_cost_maintenance_timing ") {
					maintenanceTimings++
				}
				if at := strings.Index(line, "index_cost_complete "); at >= 0 {
					var r struct {
						Copies      int  `json:"copies"`
						Records     int  `json:"source_records"`
						Drained     bool `json:"maintenance_drained"`
						QueryScreen bool `json:"frozen_query_screen_run"`
					}
					if err := json.Unmarshal([]byte(line[at+len("index_cost_complete "):]), &r); err != nil || r.Copies != copies || r.Records != copies*11 || !r.Drained || r.QueryScreen {
						t.Error("invalid completion ledger", err)
					}
					completed++
				}
			}
			if err := scanner.Err(); err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Error("index preparation failed", err)
			}
			if completed != 1 || sources != 3 || publications != 3 || inventories != 2 {
				t.Error("incomplete cost ledger", completed, sources, publications, inventories)
			}
			if maintenanceReports == 0 || maintenanceReports != maintenanceTimings {
				t.Error("incomplete maintenance accounting", maintenanceReports, maintenanceTimings)
			}
		}) {
			t.Fatal("stop at first incomplete retained-index rung")
		}
	}
}
