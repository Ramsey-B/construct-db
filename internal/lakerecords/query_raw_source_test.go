package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func TestQueryRawSourceFusion(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, mutation string
		want           error
		drift          bool
	}{
		{"valid", "", nil, false},
		{"tombstone", `UPDATE input SET deleted=true,raw_bytes=encode(''),content_hash=sha256(encode('')),profile_json=encode('')`, nil, false},
		{"duplicate_id", `INSERT INTO input SELECT * FROM input`, ErrQueryCoverage, false},
		{"bad_hash", `UPDATE input SET content_hash='wrong'`, ErrQueryCoverage, false},
		{"null_hash", `UPDATE input SET content_hash=NULL`, ErrQueryCoverage, false},
		{"null_raw", `UPDATE input SET raw_bytes=NULL`, ErrQueryCoverage, false},
		{"wrong_tenant", `UPDATE input SET tenant_id='other'`, ErrQueryCoverage, false},
		{"wrong_collection", `UPDATE input SET collection_id='other'`, ErrQueryCoverage, false},
		{"null_deleted", `UPDATE input SET deleted=NULL`, ErrQueryCoverage, false},
		{"bad_tombstone", `UPDATE input SET deleted=true`, ErrQueryCoverage, false},
		{"bad_syntax", `UPDATE input SET raw_bytes=encode('{bad'),content_hash=sha256(encode('{bad'))`, ErrQueryCoverage, false},
		{"bad_profile", `UPDATE input SET profile_json=encode('{}')`, ErrQueryCoverage, false},
		{"compact_record_evidence", `UPDATE input SET profile_json=encode(replace(decode(profile_json),'json-profile-v4','json-record-evidence-v1'))`, nil, false},
		{"type_drift", `UPDATE input SET raw_bytes=encode('{"x":true}'),content_hash=sha256(encode('{"x":true}'))`, nil, true},
		{"drift_and_integrity", `UPDATE input SET raw_bytes=encode('{"x":true}'),content_hash='bad'`, ErrQueryCoverage, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Exec(`DELETE FROM input; INSERT INTO input SELECT 't','c','id',1,'op',false,encode('{"x":"yes"}'),sha256(encode('{"x":"yes"}')),encode('{"version":"json-profile-v4","source":{"tenant_id":"t","collection_id":"c","slice":"id","snapshot":"1"},"coverage_complete":true}'),false`); err != nil {
				t.Fatal(err)
			}
			if tc.mutation != "" {
				if _, err := db.Exec(tc.mutation); err != nil {
					t.Fatal(err)
				}
			}
			var q querySQL
			_, err := q.rawSourceChecks("left", "input", q.param("t"), q.param("c"), []QueryField{{Path: []string{"x"}, Type: "string"}}, true)
			if err != nil || len(q.checks) != 3 {
				t.Fatal("expected fused integrity/coverage, incomplete, type", len(q.checks), err)
			}
			out, err := q.checkSources(context.Background(), db)
			if !errors.Is(err, tc.want) {
				t.Fatal(err, tc.want)
			}
			if err == nil && (out.args[q.sourceCheckArg-1] == int64(-1)) != tc.drift {
				t.Fatal("schema sentinel", out.args)
			}
		})
	}
}

func TestRawCollectionAggregateValidatesTheRowsItSums(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, raw, change, sum string
		want                   error
	}{
		{"wide integer", `{"x":9007199254740993}`, "", "9007199254740993", nil},
		{"wrong hash", `{"x":2}`, `UPDATE input SET content_hash='wrong'`, "", ErrQueryCoverage},
		{"invalid UTF8", `{"x":2}`, `UPDATE input SET raw_bytes=from_hex('ff'),content_hash=sha256(from_hex('ff'))`, "", ErrQueryCoverage},
		{"wrong source", `{"x":2}`, `UPDATE input SET tenant_id='other'`, "", ErrQueryCoverage},
		{"numeric spelling", `{"x":2.0}`, "", "", ErrQueryCoverage},
		{"incomplete unrelated key", `{"x":2,"z":1,"z":2}`, `UPDATE input SET profile_json=encode(replace(decode(profile_json),'"coverage_complete":true','"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys"]'))`, "2", nil},
		{"incomplete selected key", `{"x":1,"x":2}`, `UPDATE input SET profile_json=encode(replace(decode(profile_json),'"coverage_complete":true','"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys"]'))`, "", ErrQueryCoverage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const profile = `{"version":"json-profile-v4","source":{"tenant_id":"t","collection_id":"c","slice":"id","snapshot":"1"},"coverage_complete":true}`
			if _, err := db.Exec("DELETE FROM input"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("INSERT INTO input VALUES ('t','c','id',1,'op',false,?,sha256(?),?,false)", []byte(tc.raw), []byte(tc.raw), []byte(profile)); err != nil {
				t.Fatal(err)
			}
			if tc.change != "" {
				if _, err := db.Exec(tc.change); err != nil {
					t.Fatal(err)
				}
			}
			var q querySQL
			q, err := q.rawCollectionAggregate("input", q.param("t"), q.param("c"), []QueryField{{Path: []string{"x"}, Type: "integer"}})
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "wide integer" {
				if _, err := q.checkSources(context.Background(), db); err != nil {
					t.Fatal(err)
				}
				statement, err := bindQueryStatement(q.text, q.args)
				if err != nil {
					t.Fatal(err)
				}
				var key, plan string
				if err = db.QueryRow("EXPLAIN "+statement.text, statement.args...).Scan(&key, &plan); err != nil || strings.Contains(plan, "DELIM_JOIN") {
					t.Fatalf("aggregate must stream; explain error=%v\n%s", err, plan)
				}
			}
			out, err := executeLakeQuery(context.Background(), db, q, QueryCut{}, QueryPlan{Mode: "sum"}, QueryLimits{1, 4096})
			if !errors.Is(err, tc.want) || err == nil && (!out.Complete || out.Count != 1 || out.Sum == nil || *out.Sum != tc.sum) {
				t.Fatalf("result=%+v err=%v, want sum %q err %v", out, err, tc.sum, tc.want)
			}
		})
	}
}
