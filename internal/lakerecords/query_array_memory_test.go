package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// A permanent component regression for 128MiB inside referenced array members.
// The high-entropy, multi-join bucket fixture remains separate acceptance.
func TestQueryArrayMemory(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	if _, err = db.Exec(`SET memory_limit='256MB'; SET threads=2; CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 2048; start += 32 {
		_, err = db.Exec(`INSERT INTO input SELECT 't','c',i::VARCHAR,1,'op',false,raw,sha256(raw),encode(json_object('version','json-profile-v4','source',json_object('tenant_id','t','collection_id','c','slice',i::VARCHAR,'snapshot','1'),'coverage_complete',true)::VARCHAR),false FROM (SELECT i,encode(json_object('n',9007199254740993::BIGINT,'a',json_array(json_object('payload',repeat(md5(i::VARCHAR),2048),'x','yes','active',true)))::VARCHAR) raw FROM range(?,?) r(i))`, start, start+32)
		if err != nil {
			t.Fatal(err)
		}
		path := strings.ReplaceAll(filepath.Join(dir, fmt.Sprintf("part-%04d.parquet", start)), "'", "''")
		if _, err = db.Exec("COPY input TO '" + path + "' (FORMAT PARQUET); DROP TABLE input; CREATE TABLE input AS SELECT * FROM " + emptyQueryTable); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{
		"x":      {Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		"active": {Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
		"n":      {Path: []string{"n"}, Type: "integer"},
	}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	for _, mode := range []string{"count", "sum"} {
		t.Run(mode, func(t *testing.T) {
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err = db.Exec("SET memory_limit='256MB'; SET threads=2; CREATE VIEW input AS SELECT * FROM read_parquet('" + strings.ReplaceAll(filepath.Join(dir, "*.parquet"), "'", "''") + "')"); err != nil {
				t.Fatal(err)
			}
			p := QueryPlan{Collection: "c", Output: "left", Mode: mode, Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "left", Field: "active", Op: "eq", Value: []byte(`true`)}}}
			if mode == "sum" {
				p.SumField = "n"
			}
			q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
			for i := range q.checks {
				q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
			}
			out, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20})
			if err != nil || !out.Complete || out.Count != 2048 {
				t.Fatal(out, err)
			}
			if mode == "sum" && (out.Sum == nil || *out.Sum != "18446744073709553664") {
				t.Fatal("inexact widened sum", out.Sum)
			}
		})
	}
}
