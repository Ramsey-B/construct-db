package trinoapplication

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// Run once per frozen screen. Each arm is bounded and failures are retained;
// there is no retry, threshold adaptation or engine fallback in this harness.
func TestQueryEngineDecision(t *testing.T) {
	if os.Getenv("QUERY_DECISION_TEST") != "1" {
		t.Skip("explicit engine decision screen")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_APPLICATION_EXPECT_WORKERS") != "2" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("frozen resource accounting required")
	}
	preflight, cancelPreflight := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelPreflight()
	for _, c := range []struct {
		name     string
		cpu, ram int64
	}{{"collections-trino-1", 3e9, 6 << 30}, {"trino-1", 1e9, 2 << 30}, {"trino-worker-1", 1e9, 2 << 30}, {"trino-worker-2", 1e9, 2 << 30}} {
		b, err := exec.CommandContext(preflight, "/usr/local/bin/docker", "--context", "colima-json-capacity", "inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", "json-storage-count-stream-test-"+c.name).Output()
		if err != nil || strings.TrimSpace(string(b)) != strconv.FormatInt(c.cpu, 10)+" "+strconv.FormatInt(c.ram, 10) {
			t.Fatal("wrong engine envelope", c.name, string(b), err)
		}
	}
	proofs := map[string]string{}
	for _, test := range []struct {
		rung, kind string
		loaded     bool
		engines    []string
	}{
		{"base", "sum", false, []string{"duckdb", "trino"}},
		{"base", "groups", false, []string{"trino", "duckdb"}},
		{"double", "sum", false, []string{"duckdb", "trino"}},
		{"base", "sum", true, []string{"trino", "duckdb"}},
	} {
		for _, engine := range test.engines {
			label := engine + "_" + test.rung + "_" + test.kind
			if test.loaded {
				label += "_loaded"
			}
			t.Run(label, func(t *testing.T) {
				f := applicationFixture(t)
				parallel := 1
				if test.loaded {
					parallel = 2
				}
				ctx, cancel := context.WithTimeout(f.ctx, 200*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec", "-e", "GOMAXPROCS=3", "-e", "QUERY_DECISION_ENGINE="+engine, "-e", "QUERY_DECISION_RUNG="+test.rung, "-e", "QUERY_DECISION_KIND="+test.kind, "-e", fmt.Sprintf("QUERY_DECISION_CONCURRENCY=%d", parallel), "json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test", "-test.run=^TestQueryEngineDecisionChild$", "-test.v", "-test.timeout=195s")
				type childResult struct {
					wire []byte
					err  error
				}
				finished := make(chan childResult, 1)
				start := time.Now()
				go func() { wire, err := cmd.CombinedOutput(); finished <- childResult{wire, err} }()
				var records map[string]string
				var after []collectionapi.After
				col := f.prefix + "_" + engine
				if test.loaded {
					records = map[string]string{}
					// Fixed offered writes, not an unbounded load generator. Native
					// foreground reads use separate retained tables; this measures
					// resource contention, not current-head read-your-write semantics.
					for i := 0; i < 20; i++ {
						id := fmt.Sprintf("r%02d", i)
						raw := fmt.Sprintf(`{"owner":"person-%d","members":["person-%d","person-%d"],"score":%d,"enabled":true}`, i%4, i%4, (i+1)%4, i)
						began := time.Now()
						after = append(after, f.write(col, id, raw))
						records[id] = raw
						t.Logf("decision_write engine=%s ordinal=%d start_seconds=%.6f elapsed_seconds=%.6f", engine, i, began.Sub(start).Seconds(), time.Since(began).Seconds())
						if delay := time.Until(start.Add(time.Duration(i+1) * time.Second)); delay > 0 {
							timer := time.NewTimer(delay)
							select {
							case <-timer.C:
							case <-ctx.Done():
								timer.Stop()
								t.Fatal(ctx.Err())
							}
						}
					}
				}
				child := <-finished
				t.Log(string(child.wire))
				found := 0
				for _, line := range strings.Split(string(child.wire), "\n") {
					const marker = "decision_query "
					if i := strings.Index(line, marker); i >= 0 {
						var r struct {
							Exact bool   `json:"exact"`
							Proof string `json:"source_proof"`
						}
						if json.Unmarshal([]byte(line[i+len(marker):]), &r) != nil || !r.Exact || r.Proof == "" {
							t.Error("missing exact answer", line)
							continue
						}
						if old := proofs[test.rung]; old != "" && old != r.Proof {
							t.Error("different source files across arms")
						}
						proofs[test.rung] = r.Proof
						found++
					}
				}
				if child.err != nil || found != parallel {
					t.Error("decision child failed", child.err, "exact answers", found, "expected", parallel)
				}
				if test.loaded {
					f.schema(col, after, records)
					for id, raw := range records {
						if got := f.expect(col, "GET", "/records/"+id, nil, "", 200); string(got) != raw {
							t.Error("ingested bytes changed", id)
						}
					}
					// Do not charge one arm's unfinished derivation to the next arm.
					drainDeadline := time.Now().Add(90 * time.Second)
					for {
						var pending int
						err := f.db.QueryRowContext(f.ctx, `SELECT (SELECT count(*) FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.tenant=$2 AND w.requested>w.completed)+(SELECT count(*) FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)`, f.namespace, f.tenant).Scan(&pending)
						if err != nil {
							t.Fatal(err)
						}
						if pending == 0 {
							break
						}
						if time.Now().After(drainDeadline) {
							t.Fatal("post-write background drain deadline", pending)
						}
						time.Sleep(250 * time.Millisecond)
					}
					t.Logf("decision_ingestion engine=%s accepted=20 schema_records=20 exact_raw=20 ready_seconds=%.6f", engine, time.Since(start).Seconds())
				}
			})
		}
	}
}

// TestPreparedQueryEngineDecision is the release-relevant comparison. The old
// raw screen above remains a regression/diagnostic baseline; it cannot authorize
// a physical engine choice because it excludes the production preparation and
// native-registration lifecycle that the product actually intends to use.
func TestPreparedQueryEngineDecision(t *testing.T) {
	if os.Getenv("QUERY_PREPARED_DECISION_TEST") != "1" {
		t.Skip("explicit prepared engine decision screen")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_APPLICATION_EXPECT_WORKERS") != "2" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("frozen resource accounting required")
	}
	root := fmt.Sprintf("decision_%d", time.Now().Unix())
	namespace := func(rung string) string { return root + "_" + rung }
	run := func(t *testing.T, phase, rung, engine, kind string, concurrency int, timeout time.Duration) ([]byte, error) {
		t.Helper()
		_ = applicationFixture(t) // topology preflight plus whole-stack accounting
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec",
			"-e", "GOMAXPROCS=3", "-e", "QUERY_DECISION_PHASE="+phase, "-e", "QUERY_DECISION_RUNG="+rung,
			"-e", "QUERY_DECISION_NAMESPACE="+namespace(rung), "-e", "QUERY_DECISION_ENGINE="+engine,
			"-e", "QUERY_DECISION_KIND="+kind, "-e", fmt.Sprintf("QUERY_DECISION_CONCURRENCY=%d", concurrency),
			"json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test",
			"-test.run=^TestPreparedQueryEngineDecisionChild$", "-test.v", "-test.timeout="+strconv.Itoa(int(timeout.Seconds()-5))+"s")
		wire, err := cmd.CombinedOutput()
		t.Log(string(wire))
		return wire, err
	}

	prepared := map[string]bool{}
	for _, rung := range []string{"base", "double"} {
		rung := rung
		prepared[rung] = t.Run("prepare_"+rung, func(t *testing.T) {
			wire, err := run(t, "prepare", rung, "", "", 1, 5*time.Minute)
			if err != nil || !strings.Contains(string(wire), "prepared_decision_phase") {
				t.Fatal("prepared phase failed", err)
			}
		})
	}
	if !prepared["base"] || !prepared["double"] {
		t.Fatal("preparation failed; query arms not comparable")
	}

	proofs := map[string]string{}
	for _, test := range []struct {
		rung, kind string
		loaded     bool
		engines    []string
	}{
		{"base", "sum", false, []string{"duckdb", "trino"}},
		{"base", "groups", false, []string{"trino", "duckdb"}},
		{"double", "sum", false, []string{"duckdb", "trino"}},
		{"base", "sum", true, []string{"trino", "duckdb"}},
	} {
		for _, engine := range test.engines {
			engine := engine
			label := engine + "_" + test.rung + "_" + test.kind
			if test.loaded {
				label += "_loaded"
			}
			t.Run(label, func(t *testing.T) {
				f := applicationFixture(t)
				parallel := 1
				if test.loaded {
					parallel = 2
				}
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "/usr/local/bin/docker", "--context", "colima-json-capacity", "exec",
					"-e", "GOMAXPROCS=3", "-e", "QUERY_DECISION_PHASE=query", "-e", "QUERY_DECISION_ENGINE="+engine,
					"-e", "QUERY_DECISION_RUNG="+test.rung, "-e", "QUERY_DECISION_KIND="+test.kind,
					"-e", "QUERY_DECISION_NAMESPACE="+namespace(test.rung), "-e", fmt.Sprintf("QUERY_DECISION_CONCURRENCY=%d", parallel),
					"json-storage-count-stream-test-collections-trino-1", "/usr/local/bin/query-decision.test",
					"-test.run=^TestPreparedQueryEngineDecisionChild$", "-test.v", "-test.timeout=195s")
				type childResult struct {
					wire []byte
					err  error
				}
				finished := make(chan childResult, 1)
				started := time.Now()
				go func() { wire, err := cmd.CombinedOutput(); finished <- childResult{wire, err} }()
				var records map[string]string
				var after []collectionapi.After
				collection := f.prefix + "_prepared_" + engine
				if test.loaded {
					records = map[string]string{}
					for i := 0; i < 20; i++ {
						id := fmt.Sprintf("r%02d", i)
						raw := fmt.Sprintf(`{"owner":"person-%d","members":["person-%d","person-%d"],"score":%d,"enabled":true}`, i%4, i%4, (i+1)%4, i)
						after = append(after, f.write(collection, id, raw))
						records[id] = raw
						if delay := time.Until(started.Add(time.Duration(i+1) * time.Second)); delay > 0 {
							timer := time.NewTimer(delay)
							select {
							case <-timer.C:
							case <-ctx.Done():
								timer.Stop()
								t.Fatal(ctx.Err())
							}
						}
					}
				}
				child := <-finished
				t.Log(string(child.wire))
				found := 0
				for _, line := range strings.Split(string(child.wire), "\n") {
					const marker = "prepared_decision_query "
					if i := strings.Index(line, marker); i >= 0 {
						var report struct {
							Exact    bool   `json:"exact"`
							Proof    string `json:"source_proof"`
							Strategy string `json:"strategy"`
						}
						if json.Unmarshal([]byte(line[i+len(marker):]), &report) != nil || !report.Exact || report.Proof == "" || strings.Contains(report.Strategy, "raw") || report.Strategy == "" {
							t.Error("missing exact prepared answer", line)
							continue
						}
						if old := proofs[test.rung]; old != "" && old != report.Proof {
							t.Error("different typed source files across arms")
						}
						proofs[test.rung] = report.Proof
						found++
					}
				}
				if child.err != nil || found != parallel {
					t.Error("prepared decision child failed", child.err, "exact answers", found, "expected", parallel)
				}
				if test.loaded {
					f.schema(collection, after, records)
					for id, raw := range records {
						if got := f.expect(collection, "GET", "/records/"+id, nil, "", 200); string(got) != raw {
							t.Error("ingested bytes changed", id)
						}
					}
					// Keep arms independent: the next engine must not inherit this
					// arm's derivation backlog. This is also a bounded assertion that
					// concurrent reads did not strand accepted writes.
					drainDeadline := time.Now().Add(90 * time.Second)
					for {
						var pending int
						err := f.db.QueryRowContext(f.ctx, `SELECT
(SELECT count(*) FROM lake_admission.schema_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.tenant=$2 AND w.requested>w.completed)+
(SELECT count(*) FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.tenant=$2 AND w.requested>w.completed)+
(SELECT count(*) FROM lake_admission.projection_artifact_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.tenant=$2 AND w.requested>w.completed)+
(SELECT count(*) FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)+
(SELECT count(*) FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)`, f.namespace, f.tenant).Scan(&pending)
						if err != nil {
							t.Fatal(err)
						}
						if pending == 0 {
							break
						}
						if time.Now().After(drainDeadline) {
							t.Fatal("post-write background drain deadline", pending)
						}
						time.Sleep(250 * time.Millisecond)
					}
					t.Logf("prepared_decision_ingestion engine=%s accepted=20 exact_raw=20 elapsed_seconds=%.6f", engine, time.Since(started).Seconds())
				}
			})
		}
	}
	for _, rung := range []string{"base", "double"} {
		rung := rung
		t.Run("cleanup_"+rung, func(t *testing.T) {
			wire, err := run(t, "cleanup", rung, "", "", 1, 5*time.Minute)
			if err != nil || !strings.Contains(string(wire), "prepared_decision_phase") {
				t.Fatal("cleanup phase failed", err)
			}
		})
	}
}
