package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Retained synthetic fixture only. Capture plans immediately: coordinator
// history expires. No source rewrite, publication, layout sweep or acceptance
// rerun. Plan text is deliberately excluded from normal production metering.
func TestCompleteQueryScanDiagnostic(t *testing.T) {
	if os.Getenv("QUERY_SCAN_DIAGNOSTIC_TEST") != "1" {
		t.Skip("explicit retained synthetic scan diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	client, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err == nil {
		client, err = client.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	native, err := trino.New("http://trino:8080")
	if err == nil {
		native, err = native.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, rung := range []struct {
		namespace string
		copies    int64
	}{
		{"complete_query_1794511928164884987", 8192},
		{"complete_query_1794519188213503962", 131072},
	} {
		f, err := openPreparedDecisionSource(ctx, rung.namespace, "", rung.namespace, true, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.Close)
		sources, proof, files := completeCostSources(t, ctx, f, native)
		for _, kind := range []string{"field_selective", "groups"} {
			completeCostArm(t, ctx, f, native, client, sources["trino"], proof, "trino", "compiled", kind, files, 0, rung.copies)
		}
		f.Close()
	}
}

func TestCompleteQueryAggregateDiagnostic(t *testing.T) {
	if os.Getenv("QUERY_AGGREGATE_DIAGNOSTIC_TEST") != "1" {
		t.Skip("explicit matched aggregate diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	client, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err == nil {
		client, err = client.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	native, err := trino.New("http://trino:8080")
	if err == nil {
		native, err = native.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	const ns = "complete_query_1794519188213503962"
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sources, proof, files := completeCostSources(t, ctx, f, native)
	samples := map[string][]float64{}
	for rep := 0; rep < 3; rep++ {
		for _, kind := range []string{"sum", "groups"} {
			modes := []string{"native", "compiled"}
			if rep%2 != 0 {
				modes[0], modes[1] = modes[1], modes[0]
			}
			for _, mode := range modes {
				s := completeCostArm(t, ctx, f, native, client, sources["trino"], proof, "trino", mode, kind, files, rep, 131072)
				samples[mode+"/"+kind] = append(samples[mode+"/"+kind], s)
			}
		}
	}
	for _, kind := range []string{"sum", "groups"} {
		native, compiled := samples["native/"+kind], samples["compiled/"+kind]
		sort.Float64s(native)
		sort.Float64s(compiled)
		bound := 2*native[1] + 0.5
		t.Logf("aggregate_overhead kind=%s native_median=%.9f compiled_median=%.9f limit=%.9f pass=%t", kind, native[1], compiled[1], bound, compiled[1] <= bound)
		if compiled[1] > bound {
			t.Errorf("%s aggregate overhead exceeds frozen bound", kind)
		}
	}
}

func captureScanDiagnostic(t *testing.T, id, mode, kind string, repetition int, copies int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://trino:8080/v1/query/"+id+"?pruned=false", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Trino-User", "constructdb_reader")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	wire, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil || resp.StatusCode != 200 || len(wire) > 2<<20 {
		t.Fatal("scan diagnostic unavailable", resp.StatusCode, err)
	}
	var info map[string]json.RawMessage
	if err := json.Unmarshal(wire, &info); err != nil {
		t.Fatal(err)
	}
	// Never log session, credentials, headers, raw query or worker addresses.
	var stages struct {
		Stages []map[string]json.RawMessage `json:"stages"`
	}
	if err := json.Unmarshal(info["stages"], &stages); err != nil || len(stages.Stages) == 0 {
		t.Fatal("missing scan stages", err)
	}
	for _, stage := range stages.Stages {
		evidence, err := scanDiagnosticEvidence(stage)
		if err != nil {
			t.Fatal(err)
		}
		evidence["query_id"], evidence["kind"], evidence["copies"] = id, kind, copies
		evidence["mode"], evidence["repetition"] = mode, repetition
		t.Logf("scan_diagnostic %s", mustJSON(evidence))
	}
}

// Retain scan domains and residual predicates, not duplicated plan trees,
// connector storage properties, sessions, task addresses or source records.
func scanDiagnosticEvidence(stage map[string]json.RawMessage) (map[string]any, error) {
	var plan, stats map[string]any
	for key, target := range map[string]*map[string]any{"plan": &plan, "stageStats": &stats} {
		d := json.NewDecoder(bytes.NewReader(stage[key]))
		d.UseNumber()
		if err := d.Decode(target); err != nil {
			return nil, err
		}
	}
	var nodes []map[string]any
	var walk func(any)
	walk = func(value any) {
		switch n := value.(type) {
		case map[string]any:
			if n["@type"] == "tableScan" {
				table, _ := n["table"].(map[string]any)
				handle, _ := table["connectorHandle"].(map[string]any)
				x := map[string]any{"type": "tableScan", "id": n["id"]}
				for _, key := range []string{"schemaName", "tableName", "snapshotId", "enforcedPredicate", "unenforcedPredicate", "projectedColumns"} {
					x[key] = handle[key]
				}
				nodes = append(nodes, x)
			} else if n["@type"] == "filter" {
				nodes = append(nodes, map[string]any{"type": "filter", "id": n["id"], "predicate": n["predicate"]})
			} else if n["@type"] == "project" {
				nodes = append(nodes, map[string]any{"type": "project", "id": n["id"], "assignments": n["assignments"]})
			}
			for _, v := range n {
				walk(v)
			}
		case []any:
			for _, v := range n {
				walk(v)
			}
		}
	}
	walk(plan["root"])
	var operators []map[string]any
	list, _ := stats["operatorSummaries"].([]any)
	for _, value := range list {
		op, _ := value.(map[string]any)
		x := map[string]any{}
		for _, key := range []string{"planNodeId", "operatorType", "physicalInputPositions", "physicalInputDataSize", "inputPositions", "outputPositions", "totalDrivers", "addInputCpu", "getOutputCpu", "finishCpu"} {
			x[key] = op[key]
		}
		operators = append(operators, x)
	}
	return map[string]any{"stage_id": stage["stageId"], "nodes": nodes, "operators": operators}, nil
}

func TestScanDiagnosticEvidence(t *testing.T) {
	e, err := scanDiagnosticEvidence(map[string]json.RawMessage{
		"stageId":    json.RawMessage(`"q.0"`),
		"plan":       json.RawMessage(`{"root":{"@type":"tableScan","id":"1","table":{"connectorHandle":{"snapshotId":9223372036854775806,"tableName":"fixture","storageProperties":{"secret":"never-log"}}}}}`),
		"stageStats": json.RawMessage(`{"operatorSummaries":[{"planNodeId":"1","physicalInputPositions":12,"physicalInputDataSize":"64B","info":{"secret":"never-log"}},{"planNodeId":"2","physicalInputPositions":0,"operatorType":"FilterAndProjectOperator","getOutputCpu":"1.01s"}]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	wire := string(mustJSON(e))
	if strings.Contains(wire, "never-log") || !strings.Contains(wire, "9223372036854775806") || !strings.Contains(wire, "64B") || !strings.Contains(wire, "1.01s") {
		t.Fatal("lost precision or leaked unrelated diagnostics", wire)
	}
}
