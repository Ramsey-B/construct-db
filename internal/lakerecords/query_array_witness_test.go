package lakerecords

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// Fixed expected parent memberships, independent of the SQL implementation.
// In particular, a JSON-null element is not a missing element, and a numeric
// object path never becomes an array index during narrowing.
func TestArrayWitnessNarrowing(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	root := QueryField{Array: []string{}, Path: []string{}, Type: "string"}
	x := QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}
	y := QueryField{Array: []string{"a"}, Path: []string{"y"}, Type: "boolean"}
	parent := QueryField{Array: []string{"a"}, Path: []string{"owner"}, Type: "string"}
	child := QueryField{Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"x"}, Type: "string"}
	eq := func(f, v string) QueryPredicate {
		return QueryPredicate{Side: "left", Field: f, Op: "eq", Value: []byte(v)}
	}
	for _, tc := range []struct {
		name, raw string
		fields    map[string]QueryField
		preds     []QueryPredicate
		want      int64
	}{
		{"root-null", `[null]`, map[string]QueryField{"x": root}, []QueryPredicate{{Side: "left", Field: "x", Op: "null"}}, 1},
		{"root-null-not-missing", `[null]`, map[string]QueryField{"x": root}, []QueryPredicate{{Side: "left", Field: "x", Op: "missing"}}, 0},
		{"empty", `[]`, map[string]QueryField{"x": root}, []QueryPredicate{{Side: "left", Field: "x", Op: "missing"}}, 0},
		{"non-array", `{"0":"yes"}`, map[string]QueryField{"x": root}, []QueryPredicate{eq("x", `"yes"`)}, 0},
		{"encoded-array-string", `"[\"yes\"]"`, map[string]QueryField{"x": root}, []QueryPredicate{eq("x", `"yes"`)}, 0},
		{"null-container", `null`, map[string]QueryField{"x": root}, []QueryPredicate{{Side: "left", Field: "x", Op: "null"}}, 0},
		{"null-member", `{"a":[{"x":null}]}`, map[string]QueryField{"x": x}, []QueryPredicate{{Side: "left", Field: "x", Op: "null"}}, 1},
		{"missing-member", `{"a":[{}]}`, map[string]QueryField{"x": x}, []QueryPredicate{{Side: "left", Field: "x", Op: "missing"}}, 1},
		{"missing-not-null", `{"a":[{}]}`, map[string]QueryField{"x": x}, []QueryPredicate{{Side: "left", Field: "x", Op: "null"}}, 0},
		{"nonobject-element", `{"a":[null,17]}`, map[string]QueryField{"x": x}, []QueryPredicate{{Side: "left", Field: "x", Op: "missing"}}, 1},
		{"same-element", `{"a":[{"x":"yes","y":true},{"x":"yes","y":true}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{eq("x", `"yes"`), eq("y", `true`)}, 1},
		{"split-element", `{"a":[{"x":"yes","y":false},{"x":"no","y":true}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{eq("x", `"yes"`), eq("y", `true`)}, 0},
		{"contains-same-element", `{"a":[{"x":"say yes","y":true},{"x":"no","y":false}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{{Side: "left", Field: "x", Op: "contains", Value: []byte(`"yes"`)}, eq("y", `true`)}, 1},
		{"contains-split-element", `{"a":[{"x":"say yes","y":false},{"x":"no","y":true}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{{Side: "left", Field: "x", Op: "contains", Value: []byte(`"yes"`)}, eq("y", `true`)}, 0},
		{"prefix-same-element", `{"a":[{"x":"yes-now","y":true}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{{Side: "left", Field: "x", Op: "prefix", Value: []byte(`"yes-"`)}, eq("y", `true`)}, 1},
		{"not-null-split-element", `{"a":[{"x":"value","y":false},{"x":null,"y":true}]}`, map[string]QueryField{"x": x, "y": y}, []QueryPredicate{{Side: "left", Field: "x", Op: "not_null"}, eq("y", `true`)}, 0},
		{"nested-match", `{"a":[{"owner":"A","children":[{"x":"yes"}]}]}`, map[string]QueryField{"owner": parent, "x": child}, []QueryPredicate{eq("owner", `"A"`), eq("x", `"yes"`)}, 1},
		{"nested-split", `{"a":[{"owner":"A","children":[{"x":"no"}]},{"owner":"B","children":[{"x":"yes"}]}]}`, map[string]QueryField{"owner": parent, "x": child}, []QueryPredicate{eq("owner", `"A"`), eq("x", `"yes"`)}, 0},
		{"numeric-object-key", `{"a":[{"p":[{"x":"yes"}]}]}`, map[string]QueryField{"x": {Array: []string{"a"}, Path: []string{"p", "0", "x"}, Type: "string"}}, []QueryPredicate{eq("x", `"yes"`)}, 0},
		{"escaped-path", `{"a":[{"a/b":{"~x":"yes"}}]}`, map[string]QueryField{"x": {Array: []string{"a"}, Path: []string{"a/b", "~x"}, Type: "string"}}, []QueryPredicate{eq("x", `"yes"`)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var q querySQL
			var fields []QueryField
			for _, p := range tc.preds {
				fields = append(fields, tc.fields[p.Field])
			}
			raw := q.param(tc.raw)
			source := "(SELECT 'id' record_id,1 revision,sha256(encode(" + raw + ")) content_hash,encode(" + raw + ") raw_bytes,false deleted,'t' tenant_id,'c' collection_id,'op' operation_id,false projection_complete,encode('{\"version\":\"json-profile-v4\",\"source\":{\"tenant_id\":\"t\",\"collection_id\":\"c\",\"slice\":\"id\",\"snapshot\":\"1\"},\"coverage_complete\":true}') profile_json)"
			if _, e := q.rawSourceChecks("s", source, q.param("t"), q.param("c"), fields, false); e != nil {
				t.Fatal(e)
			}
			defer func() {
				if e := q.cleanupStages(db); e != nil {
					t.Error(e)
				}
			}()
			if _, e := q.checkSources(context.Background(), db); e != nil {
				t.Fatal(e)
			}
			base, e := q.rawValueSide("s", source, q.param("t"), q.param("c"), fields, true)
			if e != nil {
				t.Fatal(e)
			}
			if e = q.bindRawValues("b.j", "b.", fields); e != nil {
				t.Fatal(e)
			}
			from, conditions, e := q.arrayPredicates("s_base", "left", QueryCollection{Fields: tc.fields}, tc.preds, fields)
			if e != nil {
				t.Fatal(e)
			}
			stmt, e := bindQueryStatement("WITH "+base+" SELECT count(DISTINCT b.id) FROM "+from+" WHERE "+strings.Join(conditions, " AND "), q.args)
			if e != nil {
				t.Fatal(e)
			}
			var got int64
			if e = db.QueryRow(stmt.text, stmt.args...).Scan(&got); e != nil || got != tc.want {
				t.Fatal(got, tc.want, e)
			}
		})
	}
}
