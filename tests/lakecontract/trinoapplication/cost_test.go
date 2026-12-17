package trinoapplication

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

func TestMatchedSummaryCost(t *testing.T) {
	if os.Getenv("MATCHED_COST_TEST") != "1" {
		t.Skip("explicit matched cost run")
	}
	prefix := os.Getenv("MATCHED_COST_PREFIX")
	if !regexp.MustCompile(`^mc_[a-z0-9_]{1,24}$`).MatchString(prefix) || os.Getenv("TRINO_APPLICATION_EXPECT_WORKERS") != "2" || os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" {
		t.Fatal("frozen two-worker cost contract required")
	}
	dockerContext := os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT")
	if dockerContext == "" {
		t.Fatal("explicit Docker context")
	}
	for _, copies := range []int{32, 4096} {
		ns := fmt.Sprintf("%s_%d", prefix, copies)
		run := func(t *testing.T, phase string) string {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 190*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", dockerContext, "exec", "-e", "MATCHED_COST_PHASE="+phase, "-e", "MATCHED_COST_NAMESPACE="+ns, "-e", fmt.Sprintf("MATCHED_COST_COPIES=%d", copies), "json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/count-cost.test", "-test.run=^TestMatchedSummaryCostChild$", "-test.v", "-test.timeout=185s")
			wire, err := cmd.CombinedOutput()
			t.Log(string(wire))
			if err != nil {
				t.Fatal("cost child", phase, err)
			}
			return string(wire)
		}
		if !t.Run(fmt.Sprintf("prepare_%d", copies), func(t *testing.T) { run(t, "prepare") }) {
			return
		}
		var proof string
		for _, phase := range []string{"duckdb", "trino"} {
			if !t.Run(fmt.Sprintf("%s_%d", phase, copies), func(t *testing.T) {
				capacitymetrics.Observe(t)
				wire := run(t, phase)
				const marker = "matched_summary_cost "
				var result struct {
					SourceProof string `json:"source_proof"`
					Exact       bool   `json:"exact"`
				}
				found := false
				for _, line := range strings.Split(wire, "\n") {
					if i := strings.Index(line, marker); i >= 0 {
						if json.Unmarshal([]byte(line[i+len(marker):]), &result) != nil {
							t.Fatal("invalid result")
						}
						found = true
					}
				}
				if !found || !result.Exact || result.SourceProof == "" {
					t.Fatal("missing exact result")
				}
				if proof != "" && proof != result.SourceProof {
					t.Fatal("engines did not read identical sources")
				}
				proof = result.SourceProof
			}) {
				return
			}
		}
	}
}
