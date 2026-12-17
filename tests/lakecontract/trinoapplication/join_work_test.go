package trinoapplication

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

// Whole-stack observation begins before HTTP fixture writes, not just the final
// queries. Shared background work remains included rather than subtracted. This
// is an accounting qualification, not the frozen volume comparison.
func TestPreparedJoinWorkAccounting(t *testing.T) {
	if os.Getenv("QUERY_JOIN_WORK_TEST") != "1" {
		t.Skip("explicit local accounting qualification")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local stack accounting required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	capacitymetrics.ObserveFor(t, 6*time.Minute)
	cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec",
		"-e", "PREPARED_HOST_TEST=1",
		"-e", "LAKE_TEST_CONTROL_DSN=postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable",
		"-e", "TRINO_SUMMARY_TEST_ENDPOINT=http://trino:8080",
		"-e", "TRINO_SUMMARY_TEST_CATALOG=http://catalog:8181",
		"-e", "TRINO_SUMMARY_TEST_OBJECTS=http://objects:9000",
		"-e", "TRINO_SUMMARY_TEST_WAREHOUSE=trino_application",
		"-e", "TRINO_SUMMARY_TEST_BUCKET=trino-application",
		"-e", "LAKE_EXTENSION_DIRECTORY=/opt/duckdb/extensions",
		"json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/prepared-host.test",
		"-test.run=^TestPreparedHostJoinHTTP$", "-test.v", "-test.count=1", "-test.timeout=320s")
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
	seen := map[string]bool{}
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		at := strings.Index(line, "posting_join_http engine=")
		if at < 0 {
			continue
		}
		fields := strings.Fields(line[at:])
		if len(fields) < 8 || !strings.Contains(line, " work={") {
			t.Error("missing per-request accounting")
			continue
		}
		key := fields[1] + "/" + fields[2]
		if seen[key] {
			t.Error("duplicate case accounting", key)
		}
		seen[key] = true
	}
	if err := scanner.Err(); err != nil {
		t.Error(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Error("integrated accounting gate failed", err)
	}
	if len(seen) != 10 {
		t.Error("expected ten exact accounted queries", len(seen))
	}
}
