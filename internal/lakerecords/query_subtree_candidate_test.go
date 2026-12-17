package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

// Representation experiment only. Compact documents below are INDEPENDENT test
// records, not trusted projections of the original records. This deliberately
// adds no writer/registry/coverage bypass or new durable format to production.
// Publication proofs, mixed revisions and raw-result hydration need separate
// integrated acceptance before this representation can become an access path.
func subtreeCandidateFields() map[string]QueryField {
	return map[string]QueryField{
		"n":      {Path: []string{"n"}, Type: "integer"},
		"x":      {Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		"active": {Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
		"y":      {Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"y"}, Type: "string"},
	}
}

func subtreeCandidateMask(t *testing.T) *queryMask {
	t.Helper()
	var fields []QueryField
	for _, f := range subtreeCandidateFields() {
		fields = append(fields, f)
	}
	m, err := queryMaskFor(fields)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func subtreeCandidateDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.Exec(`SET memory_limit='256MB'; SET threads=2; SET max_temp_directory_size='512MB'; CREATE TABLE candidate(id VARCHAR, original VARCHAR, compact VARCHAR)`); err != nil {
		t.Fatal(err)
	}
	return db
}

func subtreeCandidateParquet(t *testing.T, db *sql.DB) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "candidate.parquet")
	if _, err := db.Exec("COPY candidate TO '" + strings.ReplaceAll(file, "'", "''") + "' (FORMAT PARQUET, COMPRESSION ZSTD); DROP TABLE candidate"); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestSubtreeCandidateSemantics(t *testing.T) {
	db := subtreeCandidateDB(t)
	mask := subtreeCandidateMask(t)
	// Independent membership expectations below do not derive from the pruner
	// or from running the raw query. Both sides must match those expectations.
	arrays := map[string]string{
		"hit":            `[{"x":"yes","active":true,"children":[{"y":"goal"}],"payload":"discard"}]`,
		"split":          `[{"x":"yes","active":false,"children":[{"y":"goal"}]},{"x":"no","active":true,"children":[{"y":"goal"}]}]`,
		"duplicate":      `[{"x":"yes","active":true,"children":[{"y":"goal"},{"y":"goal"}]},{"x":"yes","active":true,"children":[{"y":"goal"}]}]`,
		"ancestor-split": `[{"x":"yes","active":true,"children":[{"y":"other"}]},{"x":"no","active":true,"children":[{"y":"goal"}]}]`,
		"null":           `null`,
		"empty":          `[]`,
		"missing":        ``,
		"null-members":   `[null,{}, {"x":null,"active":true,"children":[null,{}]}]`,
	}
	originals := map[string]string{}
	for id, array := range arrays {
		raw := `{"n":9007199254740993,"unselected":"discard"`
		if array != "" {
			raw += `,"a":` + array
		}
		raw += "}\n "
		originals[id] = raw
		compact, err := mask.prune([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("INSERT INTO candidate VALUES (?,?,?)", id, raw, string(compact)); err != nil {
			t.Fatal(err)
		}
	}
	file := subtreeCandidateParquet(t, db)
	for _, column := range []string{"original", "compact"} {
		// Rehashing compact documents here is explicitly a standalone test
		// source, NOT the proposed revision-bound original-data proof.
		_, err := db.Exec(`CREATE OR REPLACE VIEW input AS SELECT 't' tenant_id,'c' collection_id,id record_id,1::BIGINT revision,'op' operation_id,false deleted,encode(` + column + `) raw_bytes,sha256(encode(` + column + `)) content_hash,encode(json_object('version','json-profile-v4','source',json_object('tenant_id','t','collection_id','c','slice',id,'snapshot','1'),'coverage_complete',true)::VARCHAR) profile_json,false projection_complete FROM read_parquet('` + strings.ReplaceAll(file, "'", "''") + `')`)
		if err != nil {
			t.Fatal(err)
		}
		for _, nested := range []bool{false, true} {
			wantIDs, wantSum := []string{"ancestor-split", "duplicate", "hit"}, "27021597764222979"
			if nested {
				wantIDs, wantSum = []string{"duplicate", "hit"}, "18014398509481986"
			}
			for _, mode := range []string{"count", "sum", "records"} {
				t.Run(fmt.Sprintf("%s/nested=%t/%s", column, nested, mode), func(t *testing.T) {
					cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: subtreeCandidateFields()}}}
					cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
					plan := QueryPlan{Collection: "c", Output: "left", Mode: mode, Predicates: []QueryPredicate{
						{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)},
						{Side: "left", Field: "active", Op: "eq", Value: []byte(`true`)},
					}}
					if nested {
						plan.Predicates = append(plan.Predicates, QueryPredicate{Side: "left", Field: "y", Op: "eq", Value: []byte(`"goal"`)})
					}
					if mode == "sum" {
						plan.SumField = "n"
					}
					limits := QueryLimits{10, 1 << 20}
					q, err := compileLakeQuery(cut, cat, plan, limits)
					if err != nil {
						t.Fatal(err)
					}
					q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
					for i := range q.checks {
						q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
					}
					out, err := executeLakeQuery(context.Background(), db, q, cut, plan, limits)
					if err != nil || !out.Complete || out.Count != int64(len(wantIDs)) {
						t.Fatalf("result=%+v error=%v", out, err)
					}
					if mode == "sum" && (out.Sum == nil || *out.Sum != wantSum) {
						t.Fatal("inexact or multiplied parent sum", out.Sum)
					}
					if mode == "records" {
						var ids []string
						for _, record := range out.Records {
							ids = append(ids, record.ID)
							if column == "original" && record.Raw != originals[record.ID] {
								t.Fatal("original bytes changed")
							}
						}
						sort.Strings(ids)
						if !reflect.DeepEqual(ids, wantIDs) {
							t.Fatal("membership", ids, wantIDs)
						}
					}
				})
			}
		}
	}
}

func TestSubtreeCandidateShapeAndDrift(t *testing.T) {
	mask := subtreeCandidateMask(t)
	var fields []QueryField
	for _, f := range subtreeCandidateFields() {
		fields = append(fields, f)
	}
	contract, err := queryspec.NewFieldContract(fields)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		raw, want string
		valid     bool
	}{
		{`{"a":[{},null,{"x":null},{"children":[]},{"children":null},{"children":[{},null,{"y":"goal","extra":1}]}],"other":1}`, `{"a":[{},null,{"x":null},{"children":[]},{"children":null},{"children":[{},null,{"y":"goal"}]}]}`, true},
		{`{"n":9223372036854775807,"a":[]}`, `{"a":[],"n":9223372036854775807}`, true},
		{`{"n":-9223372036854775808}`, `{"n":-9223372036854775808}`, true},
		{`{"n":1.00}`, `{"n":1.00}`, false},
		{`{"n":1e3}`, `{"n":1e3}`, false},
		{`{"n":9223372036854775808}`, `{"n":9223372036854775808}`, false},
		{`{"a":true}`, `{"a":true}`, false},
		{`{"a":[17]}`, `{"a":[17]}`, false},
		{`{"a":[{"x":17}]}`, `{"a":[{"x":17}]}`, false},
		{`{"a":[{"children":{}}]}`, `{"a":[{"children":{}}]}`, false},
	} {
		compact, err := mask.prune([]byte(tc.raw))
		if err != nil || string(compact) != tc.want {
			t.Fatalf("raw=%s compact=%s err=%v", tc.raw, compact, err)
		}
		for _, doc := range []string{tc.raw, string(compact)} {
			valid, err := contract.Validate(context.Background(), []byte(doc))
			if err != nil || valid != tc.valid {
				t.Fatalf("doc=%s valid=%t want=%t err=%v", doc, valid, tc.valid, err)
			}
		}
	}
	// Compaction cannot certify original coverage: selected duplicate keys are
	// lost. Keep this counterexample explicit in the representation decision.
	raw := []byte(`{"a":[{"x":"no","x":"yes"}]}`)
	compact, err := mask.prune(raw)
	if err != nil || string(compact) != `{"a":[{"x":"yes"}]}` {
		t.Fatal(string(compact), err)
	}
}

func TestSubtreeCandidateColumnBytes(t *testing.T) {
	for _, distinct := range []bool{false, true} {
		t.Run(fmt.Sprintf("distinct=%t", distinct), func(t *testing.T) {
			testSubtreeCandidateColumnBytes(t, distinct)
		})
	}
}

func testSubtreeCandidateColumnBytes(t *testing.T, distinct bool) {
	t.Helper()
	db := subtreeCandidateDB(t)
	mask := subtreeCandidateMask(t)
	var rawBytes, compactBytes int
	for i := 0; i < 256; i++ {
		var payload strings.Builder
		for block := 0; block < 1024; block++ {
			fmt.Fprintf(&payload, "%x", sha256.Sum256([]byte(fmt.Sprintf("subtree:%d:%d", i, block))))
		}
		x := "yes"
		if distinct {
			x = fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("selected:%d", i))))
		}
		raw := fmt.Sprintf(`{"n":9007199254740993,"a":[{"x":"%s","active":true,"payload":"%s"}]}`, x, payload.String())
		compact, err := mask.prune([]byte(raw))
		if err != nil || !json.Valid(compact) || bytes.Contains(compact, []byte("payload")) {
			t.Fatal("invalid compaction", err)
		}
		rawBytes += len(raw)
		compactBytes += len(compact)
		if _, err = db.Exec("INSERT INTO candidate VALUES (?,?,?)", fmt.Sprint(i), raw, string(compact)); err != nil {
			t.Fatal(err)
		}
	}
	file := subtreeCandidateParquet(t, db)
	var originalColumn, compactColumn int64
	if err := db.QueryRow(`SELECT sum(total_compressed_size) FILTER(WHERE path_in_schema='original'),sum(total_compressed_size) FILTER(WHERE path_in_schema='compact') FROM parquet_metadata(?)`, file).Scan(&originalColumn, &compactColumn); err != nil {
		t.Fatal(err)
	}
	if originalColumn <= 0 || compactColumn <= 0 || compactColumn*10 >= originalColumn {
		t.Fatalf("insufficient column-byte reduction: original=%d compact=%d", originalColumn, compactColumn)
	}
	var rows int
	predicate := "'yes'"
	if distinct {
		predicate = "sha256('selected:' || id)"
	}
	if err := db.QueryRow(`SELECT count(*) FROM read_parquet(?) WHERE json_extract_string(compact,'$.a[0].x')=`+predicate, file).Scan(&rows); err != nil || rows != 256 {
		t.Fatal("Parquet round trip", rows, err)
	}
	t.Logf("candidate_column_bytes distinct=%t rows=256 raw_json=%d compact_json=%d original_parquet_column=%d compact_parquet_column=%d ratio=%.2f (column chunks only; excludes identity, proofs, profiles, footers, fallback and raw hydration; not measured query I/O or speedup)", distinct, rawBytes, compactBytes, originalColumn, compactColumn, float64(originalColumn)/float64(compactColumn))
}
