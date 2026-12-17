package trino

import (
	"context"
	"encoding/json"
	"math/big"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

var capacityRungs = []struct {
	name   string
	copies int64
}{{"small", 32}, {"base", 32768}, {"double", 65536}}

func capacitySum(copies int64) string {
	perCopy, _ := new(big.Int).SetString("9007199254741009", 10)
	return perCopy.Mul(perCopy, big.NewInt(copies)).String()
}

// This is a native execution prerequisite, NOT admission, automatic inference,
// durable summary publication, an ingestion benchmark or a live-model test.
// Preparation is one-shot and separate; measurements reuse exactly those files.
func TestCapacityNativeQuery(t *testing.T) {
	phase := os.Getenv("TRINO_CAPACITY_PHASE")
	if phase == "" {
		t.Skip("requires explicitly enabled capped local capacity stack")
	}
	schema := os.Getenv("TRINO_CAPACITY_SCHEMA")
	workers, err := strconv.Atoi(os.Getenv("TRINO_CAPACITY_WORKERS"))
	if !regexp.MustCompile(`^t3_[a-z0-9_]{1,45}$`).MatchString(schema) || (workers != 2 && workers != 4) || (phase != "prepare" && phase != "measure") {
		t.Fatal("invalid frozen capacity configuration")
	}
	c, err := New(os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	query := func(t *testing.T, ctx context.Context, statement string) Result {
		t.Helper()
		step, done := context.WithTimeout(ctx, 120*time.Second)
		defer done()
		out, e := c.Query(step, statement)
		if e != nil {
			t.Fatalf("query %s: %v (statement bytes=%d); retained fixture %s", out.ID, e, len(statement), schema)
		}
		return out
	}
	active, err := singleInt(query(t, ctx, "SELECT count(*) FROM system.runtime.nodes WHERE state='active' AND NOT coordinator"))
	if err != nil || active != int64(workers) {
		t.Fatal("wrong active worker count", active, workers, err)
	}
	cat, records, cases := querytest.PlanFixture()
	if phase == "prepare" {
		query(t, ctx, "CREATE SCHEMA lake."+schema)
		for _, rung := range capacityRungs {
			for _, col := range []string{"assets", "people", "teams"} {
				var ids, rows []string
				for id := range records[col] {
					ids = append(ids, id)
				}
				sort.Strings(ids)
				for _, id := range ids {
					rows = append(rows, "("+literal(id)+","+literal(records[col][id])+")")
				}
				raw := "raw"
				for _, key := range []string{"u1", "u2", "u3", "g1", "g2"} {
					raw = "replace(" + raw + "," + literal(`"`+key+`"`) + "," + literal(`"`+key+`_`) + "||CAST(k AS VARCHAR)||'\"')"
				}
				name := "lake." + schema + "." + rung.name + "_" + col
				statement := "CREATE TABLE " + name + " WITH (format='PARQUET',format_version=2,partitioning=ARRAY['bucket(record_id,32)']) AS " +
					"WITH copies AS (SELECT i,CASE WHEN mod(i,4)=0 THEN BIGINT '0' ELSE i END k FROM (SELECT CAST(x AS BIGINT)*256+y i FROM UNNEST(sequence(0,255)) a(x) CROSS JOIN UNNEST(sequence(0,255)) b(y)) WHERE i<" + strconv.FormatInt(rung.copies, 10) + "), " +
					"documents AS (SELECT id||'_'||CAST(i AS VARCHAR) record_id,to_utf8(" + raw + ") raw_bytes FROM (VALUES " + strings.Join(rows, ",") + ") v(id,raw) CROSS JOIN copies) " +
					"SELECT 'tenant' tenant_id," + literal(col) + " collection_id,record_id,BIGINT '1' revision,'op' operation_id,false deleted,raw_bytes,lower(to_hex(sha256(raw_bytes))) content_hash," +
					"to_utf8('{\"version\":\"json-record-evidence-v1\",\"source\":{\"tenant_id\":\"tenant\",\"collection_id\":\"" + col + "\",\"slice\":\"'||record_id||'\",\"snapshot\":\"1\"},\"coverage_complete\":true}') profile_json,false projection_complete FROM documents"
				start := time.Now()
				result := query(t, ctx, statement)
				if result.UpdateCount == nil || *result.UpdateCount != rung.copies*int64(len(records[col])) {
					t.Fatal("fixture row count", result.UpdateCount)
				}
				t.Logf("capacity_prepare table=%s rows=%d elapsed_ms=%d query=%s", name, *result.UpdateCount, time.Since(start).Milliseconds(), result.ID)
			}
		}
		return
	}
	for _, rung := range capacityRungs {
		if workers == 2 && rung.name == "double" {
			continue
		}
		t.Run(rung.name, func(t *testing.T) {
			planCtx, done := context.WithTimeout(ctx, 180*time.Second)
			defer done()
			pressureBefore := readCapacityPressure(t, planCtx)
			pressureStarted := time.Now()
			if pressureBefore.FullAverage10 > 1 {
				t.Fatalf("invalid capacity environment: bucket full-memory-stall avg10 %.2f%% > 1%%; fix/isolate the environment, do not tune worker limits", pressureBefore.FullAverage10)
			}
			in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
			for _, col := range []string{"assets", "people", "teams"} {
				name := rung.name + "_" + col
				// Reject mutated/preexisting fixtures instead of silently comparing
				// different snapshots between worker counts.
				history := query(t, planCtx, `SELECT snapshot_id FROM "lake"."`+schema+`"."`+name+`$history"`)
				snapshot, e := singleInt(history)
				if e != nil {
					t.Fatal("fixture must have exactly one immutable snapshot", e)
				}
				in.Sources[col] = QuerySource{Table: TableName{"lake", schema, name}, SnapshotID: snapshot}
			}
			program, e := CompileQuery(in, cases[1].Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20})
			if e != nil {
				t.Fatal(e)
			}
			start := time.Now()
			cpuMS := int64(0)
			statements := 0
			measured := func(kind, sql string) Result {
				result := query(t, planCtx, sql)
				profile, e := c.Profile(planCtx, result.ID)
				if e != nil {
					t.Fatal("missing query metrics", e)
				}
				if profile.Stats.TotalCPUTime == "" || profile.Stats.SpilledDataSize == "" || profile.Stats.PeakUserMemoryReservation == "" || profile.Stats.PhysicalInputDataSize == "" {
					t.Fatal("incomplete capacity metrics", profile.Stats)
				}
				cpuMS += result.Stats.CPUTimeMillis
				statements++
				wire, _ := json.Marshal(struct {
					Kind    string  `json:"kind"`
					Result  Result  `json:"result"`
					Profile Profile `json:"profile"`
				}{kind, result, profile})
				t.Logf("capacity_statement %s", wire)
				return result
			}
			for _, group := range []struct {
				name       string
				statements []string
			}{{"integrity", program.Integrity}, {"coverage", program.Coverage}, {"contracts", program.Contracts}, {"transforms", program.Transforms}} {
				for _, sql := range group.statements {
					bad, e := singleInt(measured(group.name, sql))
					if e != nil || bad != 0 {
						t.Fatal("source guard", group.name, bad, e)
					}
				}
			}
			status := measured("summary", program.Summary)
			out, e := program.DecodeOutput(status, nil)
			if e != nil || out.Count != 3*rung.copies || out.Sum == nil || *out.Sum != capacitySum(rung.copies) {
				t.Fatal("exact scaled oracle", out, e)
			}
			wire, _ := json.Marshal(struct {
				Schema     string                 `json:"schema"`
				Workers    int                    `json:"workers"`
				Rung       string                 `json:"rung"`
				Copies     int64                  `json:"copies"`
				Sources    map[string]QuerySource `json:"sources"`
				ElapsedMS  int64                  `json:"elapsed_ms"`
				CPUMS      int64                  `json:"cpu_ms"`
				Statements int                    `json:"statements"`
				Count      int64                  `json:"count"`
				Sum        string                 `json:"sum"`
			}{schema, workers, rung.name, rung.copies, in.Sources, time.Since(start).Milliseconds(), cpuMS, statements, out.Count, *out.Sum})
			t.Logf("capacity_answer %s", wire)
			pressureAfter := readCapacityPressure(t, planCtx)
			elapsed := time.Since(pressureStarted)
			t.Logf("capacity_bucket_pressure before=%+v after=%+v", pressureBefore, pressureAfter)
			stallMicros := pressureAfter.FullMicros - pressureBefore.FullMicros
			if stallMicros < 0 || float64(stallMicros) > float64(elapsed.Microseconds())*0.05 {
				t.Fatal("invalid capacity timing: bucket restarted or full memory stalls exceeded 5% of measured wall time")
			}
		})
		if t.Failed() {
			break
		}
	}
}

func TestCapacityOracle(t *testing.T) {
	if capacitySum(32) != "288230376151712288" || capacitySum(0) != "0" {
		t.Fatal("exact scaled sum")
	}
	for _, rung := range capacityRungs {
		if rung.copies < 1 || rung.copies > 65536 || rung.copies%4 != 0 {
			t.Fatal(rung)
		}
	}
}
