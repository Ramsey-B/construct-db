package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestQueryConsolidatedValidation(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := strings.ReplaceAll(filepath.Join(t.TempDir(), "merged.parquet"), "'", "''")
	// Fixture generation is not the measured reader. Close it before opening
	// a fresh256MB engine, just as the retained physical-layout diagnosis did.
	if _, err = db.Exec(`SET memory_limit='1GB'; SET threads=2; CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 2048; start += 32 {
		_, err = db.Exec(`INSERT INTO input SELECT 't','c',i::VARCHAR,1,'op',false,raw,sha256(raw),encode(json_object('version','json-profile-v4','source',json_object('tenant_id','t','collection_id','c','slice',i::VARCHAR,'snapshot','1'),'coverage_complete',true)::VARCHAR),false FROM (SELECT i,encode(json_object('id',i::VARCHAR,'n',9007199254740993::BIGINT,'a',json_array(json_object('payload',repeat(md5(i::VARCHAR),2048),'x','yes','active',true)))::VARCHAR) raw FROM range(?,?) r(i))`, start, start+32)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("COPY input TO '" + path + "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)"); err != nil {
		t.Fatal(err)
	}
	var original string
	if err = db.QueryRow("SELECT decode(raw_bytes) FROM input WHERE record_id='0'").Scan(&original); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db, err = sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("SET memory_limit='256MB'; SET threads=2; CREATE VIEW input AS SELECT * FROM read_parquet('" + path + "')"); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("LAKE_CONSOLIDATED_DIAG") == "1" {
		for _, c := range []struct{ name, sql string }{
			{"valid_json", `SELECT count(*) FILTER (WHERE NOT json_valid(decode(raw_bytes))) FROM input`},
			{"profile_only", `SELECT count(*) FILTER (WHERE profile[3] IS DISTINCT FROM 'true'::JSON) FROM (SELECT ` + queryProfileEvidence + ` profile FROM input)`},
		} {
			var n int64
			start := time.Now()
			err := db.QueryRow(c.sql).Scan(&n)
			t.Logf("control=%s blocked=%d elapsed_ms=%d error=%v", c.name, n, time.Since(start).Milliseconds(), err)
		}
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{
		"x":      {Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		"active": {Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
		"n":      {Path: []string{"n"}, Type: "integer"},
		"id":     {Path: []string{"id"}, Type: "string"},
	}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	p := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "left", Field: "active", Op: "eq", Value: []byte(`true`)}}}
	q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
	for i := range q.checks {
		q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
	}
	ctx := context.Background()
	if os.Getenv("LAKE_CONSOLIDATED_DIAG") == "1" {
		ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
			if e.End {
				t.Logf("phase=%s index=%d elapsed_ms=%d", e.Phase, e.Index, e.Elapsed.Milliseconds())
			}
		})
	}
	start := time.Now()
	out, err := executeLakeQuery(ctx, db, q, cut, p, QueryLimits{10, 1 << 20})
	t.Logf("count=%d elapsed_ms=%d error=%v", out.Count, time.Since(start).Milliseconds(), err)
	if err != nil || !out.Complete || out.Count != 2048 {
		t.Fatal(out, err)
	}
	run := func(plan QueryPlan) (QueryResult, error) {
		t.Helper()
		compiled, e := compileLakeQuery(cut, cat, plan, QueryLimits{10, 1 << 20})
		if e != nil {
			t.Fatal(e)
		}
		compiled.text = strings.ReplaceAll(compiled.text, emptyQueryTable, "input")
		for i := range compiled.checks {
			compiled.checks[i].text = strings.ReplaceAll(compiled.checks[i].text, emptyQueryTable, "input")
		}
		return executeLakeQuery(context.Background(), db, compiled, cut, plan, QueryLimits{10, 1 << 20})
	}
	sum := p
	sum.Mode, sum.SumField = "sum", "n"
	start = time.Now()
	out, err = run(sum)
	if err != nil || !out.Complete || out.Count != 2048 || out.Sum == nil || *out.Sum != "18446744073709553664" {
		t.Fatal("exact sum", out, err)
	}
	t.Logf("sum=%s elapsed_ms=%d", *out.Sum, time.Since(start).Milliseconds())
	raw := p
	raw.Mode = "records"
	raw.Predicates = append(raw.Predicates, QueryPredicate{Side: "left", Field: "id", Op: "eq", Value: []byte(`"0"`)})
	start = time.Now()
	out, err = run(raw)
	if err != nil || !out.Complete || out.Count != 1 || len(out.Records) != 1 || out.Records[0].Raw != original {
		t.Fatal("original bytes", err)
	}
	t.Logf("raw_exact=true elapsed_ms=%d", time.Since(start).Milliseconds())
	for _, tc := range []struct {
		name, raw string
		want      error
	}{
		{"nonmatching_type_drift", `{"id":"2047","a":[{"x":"no","active":17}]}`, ErrQuerySchemaChanged},
		{"nonmatching_invalid_json", `{"id":}`, ErrQueryCoverage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Corrupt only the last, nonmatching record; bind the new hash so this
			// tests syntax/types rather than accidentally failing only integrity.
			value := "'" + strings.ReplaceAll(tc.raw, "'", "''") + "'"
			_, err = db.Exec("CREATE OR REPLACE VIEW input AS SELECT * REPLACE (CASE WHEN record_id='2047' THEN encode(" + value + ") ELSE raw_bytes END AS raw_bytes, CASE WHEN record_id='2047' THEN sha256(encode(" + value + ")) ELSE content_hash END AS content_hash) FROM read_parquet('" + path + "')")
			if err != nil {
				t.Fatal(err)
			}
			got, e := run(p)
			if !errors.Is(e, tc.want) || got.Complete {
				t.Fatalf("off-filter bad row accepted: %v %v", got.Complete, e)
			}
		})
	}
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				t.Logf("process_peak_including_seed=%s engine_reader=256MB", line)
			}
		}
	}
}
