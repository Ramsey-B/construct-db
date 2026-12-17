package lakerecords

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/schemacatalog"
)

func TestSegmentKeySQLConformance(t *testing.T) {
	db, e := sql.Open("duckdb", "")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	ptr := func(s string) *string { return &s }
	values := []*string{nil, ptr(""), ptr("a"), ptr("a:b"), ptr("a|b"), ptr("é"), ptr("bad\x00"), ptr(strings.Repeat("é", 2049))}
	fields := map[string]QueryField{"a": {Path: []string{"a.b"}, Type: "string"}, "b": {Path: []string{"b"}, Type: "string"}}
	cases := 0
	for _, projected := range []bool{false, true} {
		for _, sep := range []string{":", "/", "|"} {
			for _, a := range values {
				for _, b := range values {
					tr := &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{"a", "b"}, Separator: sep, Prefix: "literal'--:", Suffix: "end"}
					want, expectedErr := tr.Evaluate([]*string{a, b})
					q := querySQL{}
					if projected {
						q.bindProjected("j", "", []QueryField{fields["a"], fields["b"]})
					}
					value, typ, invalid, e := q.keyValue("j", "", tr, fields)
					if e != nil || typ != "string" {
						t.Fatal(e, typ)
					}
					raw, _ := json.Marshal(map[string]*string{"a.b": a, "b": b})
					source := "(SELECT CAST(" + q.param(string(raw)) + " AS JSON) j)"
					if projected {
						source = "(SELECT j,json_extract_string(j,'/a.b') qv_0,json_type(j,'/a.b') qt_0,json_extract_string(j,'/b') qv_1,json_type(j,'/b') qt_1 FROM " + source + ")"
					}
					var got sql.NullString
					var bad bool
					if e = db.QueryRow("SELECT "+value+",coalesce("+invalid+",false) FROM "+source, q.args...).Scan(&got, &bad); e != nil {
						t.Fatal(e)
					}
					if bad != (expectedErr != nil) || !bad && (got.Valid != (want != nil) || got.Valid && got.String != *want) {
						t.Fatalf("projected=%v sep=%q got=%+v bad=%v want=%v err=%v", projected, sep, got, bad, want, expectedErr)
					}
					cases++
				}
			}
		}
	}
	t.Logf("%d raw/projected SQL cases match the shared Go operator contract", cases)
}

func TestDelimiterPrefixSQLConformance(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ptr := func(s string) *string { return &s }
	values := []*string{nil, ptr("ATP-001"), ptr("ATP"), ptr("-ATP"), ptr("ATP-"), ptr("eng_device_7")}
	fields := map[string]QueryField{"name": {Path: []string{"name"}, Type: "string"}}
	for _, separator := range []string{"-", "_"} {
		for _, input := range values {
			tr := &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"name"}, Separator: separator}
			want, expectedErr := tr.Evaluate([]*string{input})
			q := querySQL{}
			value, typ, invalid, e := q.keyValue("j", "", tr, fields)
			if e != nil || typ != "string" {
				t.Fatal(e, typ)
			}
			raw, _ := json.Marshal(map[string]*string{"name": input})
			var got sql.NullString
			var bad bool
			statement := "SELECT " + value + ",coalesce(" + invalid + ",false) FROM (SELECT CAST(" + q.param(string(raw)) + " AS JSON) j)"
			if e = db.QueryRow(statement, q.args...).Scan(&got, &bad); e != nil {
				t.Fatal(statement, q.args, e)
			}
			if bad != (expectedErr != nil) || !bad && (got.Valid != (want != nil) || got.Valid && got.String != *want) {
				t.Fatalf("separator=%q input=%v got=%+v bad=%v want=%v err=%v", separator, input, got, bad, want, expectedErr)
			}
		}
	}
}
