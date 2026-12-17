package lakerecords

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// Component reproduction of the raw compiler pipeline, independent of bucket
// discovery/model calls. Same 512*64KiB input and 256MB budget as the volume gate.
func TestQueryRawVolume(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`SET memory_limit='256MB'; SET threads=2; CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 512; start += 32 {
		_, err = db.Exec(`INSERT INTO input SELECT 't','c',i::VARCHAR,1,'op',false,raw,sha256(raw),encode(json_object('version','json-profile-v4','source',json_object('tenant_id','t','collection_id','c','slice',i::VARCHAR,'snapshot','1'),'coverage_complete',true)::VARCHAR),false FROM (SELECT i,encode(json_object('padding',repeat(md5(i::VARCHAR),2048),'a',json('[{"x":"yes","active":true}]'))::VARCHAR) raw FROM range(?,?) r(i))`, start, start+32)
		if err != nil {
			t.Fatal(err)
		}
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{
		"x":      {Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		"active": {Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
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
	out, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20})
	if err != nil || !out.Complete || out.Count != 512 {
		t.Fatal(out.Count, err)
	}
	if _, err = db.Exec(`UPDATE input SET raw_bytes=encode('{broken'),content_hash=sha256(encode('{broken')) WHERE record_id='511'`); err != nil {
		t.Fatal(err)
	}
	if _, err = executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20}); err != ErrQueryCoverage {
		t.Fatal("malformed raw bypassed streaming validation", err)
	}
	if _, err = db.Exec(`UPDATE input SET content_hash='corrupt' WHERE record_id='511'`); err != nil {
		t.Fatal(err)
	}
	if _, err = executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20}); err != ErrQueryCoverage {
		t.Fatal("source check skipped", err)
	}
	p.Predicates[0].Value = []byte(`"absent"`)
	q, err = compileLakeQuery(cut, cat, p, QueryLimits{10, 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
	for i := range q.checks {
		q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
	}
	if _, err = executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20}); err != ErrQueryCoverage {
		t.Fatal("empty matching set bypassed source validation", err)
	}
}
