package trino

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

// This is a native dialect/immutable-source test, NOT production query admission
// or whole-source coverage validation. Only these private test tables are changed.
func TestQueryExpressionsTrinoIceberg(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires local Trino/MinIO/REST stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	bootstrapSummaryLake(t, ctx)
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) Result {
		t.Helper()
		r, e := c.Query(ctx, sql)
		if e != nil {
			t.Fatalf("native query: %v\n%s", e, sql)
		}
		return r
	}
	schema := fmt.Sprintf("query_expr_%d", time.Now().UnixNano())
	name, _ := (TableName{"lake", schema, "source"}).sql()
	query("CREATE SCHEMA lake." + schema)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed private fixture", schema)
			return
		}
		cleanup, done := context.WithTimeout(context.Background(), 20*time.Second)
		defer done()
		for _, sql := range []string{"DROP TABLE " + name, "DROP SCHEMA lake." + schema} {
			if _, e := c.Query(cleanup, sql); e != nil {
				t.Error(e)
			}
		}
	})
	query("CREATE TABLE " + name + " (id VARCHAR,raw_bytes VARBINARY) WITH (format='PARQUET',format_version=2)")
	cases := querytest.Predicates()
	tuples := []string{}
	for _, tc := range cases {
		tuples = append(tuples, "("+literal(tc.Name)+",to_utf8("+literal(tc.Raw)+"))")
	}
	arrayRows := map[string]string{
		"same":           `{"owners":[{"id":"u1","enabled":true},{"id":"u2","enabled":false}]}`,
		"split":          `{"owners":[{"id":"u1","enabled":false},{"id":"u2","enabled":true}]}`,
		"duplicates":     `{"owners":[{"id":"u1","enabled":true},{"id":"u1","enabled":true}]}`,
		"empty":          `{"owners":[]}`,
		"nested-same":    `{"teams":[{"name":"one","members":[{"id":"u1","enabled":true}]}]}`,
		"nested-split":   `{"teams":[{"name":"one","members":[{"id":"u2","enabled":true}]},{"name":"two","members":[{"id":"u1","enabled":true}]}]}`,
		"root-null":      `[null,"u1"]`,
		"compound-split": `{"owners":[{"id":"u1","realm":"other"},{"id":"u2","realm":"r1"}]}`,
		"compound-same":  `{"owners":[{"id":"u1","realm":"r1"},{"id":"u2","realm":"other"}]}`,
		"array-integer":  `{"numbers":[9007199254740993]}`,
		"array-exponent": `{"numbers":[9007199254740993e0]}`,
		"array-decimal":  `{"numbers":[9007199254740993.0]}`,
	}
	for id, raw := range arrayRows {
		tuples = append(tuples, "("+literal(id)+",to_utf8("+literal(raw)+"))")
	}
	query("INSERT INTO " + name + " VALUES " + strings.Join(tuples, ","))
	snapshot, err := singleInt(query(`SELECT snapshot_id FROM "lake"."` + schema + `"."source$history" ORDER BY made_current_at DESC LIMIT 1`))
	if err != nil {
		t.Fatal(err)
	}
	var dialect queryExpressions
	source := "(SELECT id," + dialect.jsonDocument("from_utf8(raw_bytes)") + " j FROM " + name + " FOR VERSION AS OF " + strconv.FormatInt(snapshot, 10) + ")"
	// Advance the table head before any compiled reads. Every test still uses
	// the captured snapshot rather than silently falling forward to latest.
	query("DELETE FROM " + name + " WHERE id='same'")
	query("INSERT INTO " + name + " VALUES ('new-only',to_utf8('{\"owners\":[{\"id\":\"u1\",\"enabled\":true}]}'))")
	t.Run("shared-predicate-oracle", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.Name, func(t *testing.T) {
				var q queryExpressions
				condition, e := q.predicate("b.j", tc.Field, tc.Predicate)
				if e != nil {
					t.Fatal(e)
				}
				body := "SELECT coalesce((" + condition + "),false) FROM " + source + " b CROSS JOIN query_parameters p WHERE b.id=" + q.param(tc.Name)
				sql, e := q.statement(body)
				if e != nil {
					t.Fatal(e)
				}
				r := query(sql)
				if len(r.Rows) != 1 || len(r.Rows[0]) != 1 || string(r.Rows[0][0]) != strconv.FormatBool(tc.Want) {
					t.Fatalf("want %v, got %s", tc.Want, r.Rows)
				}
			})
		}
	})
	pred := func(id, op, value string) queryspec.Predicate {
		return queryspec.Predicate{Field: id, Op: op, Value: json.RawMessage(value)}
	}
	for _, tc := range []struct {
		name   string
		fields map[string]queryspec.Field
		preds  []queryspec.Predicate
		keys   []string
		want   []string
	}{
		{"same-member", map[string]queryspec.Field{"id": {Array: []string{"owners"}, Path: []string{"id"}, Type: "string"}, "flag": {Array: []string{"owners"}, Path: []string{"enabled"}, Type: "boolean"}}, []queryspec.Predicate{pred("id", "eq", `"u1"`), pred("flag", "eq", `true`)}, nil, []string{"duplicates", "same"}},
		{"nested-member", map[string]queryspec.Field{"name": {Array: []string{"teams"}, Path: []string{"name"}, Type: "string"}, "id": {Array: []string{"teams"}, Nested: [][]string{{"members"}}, Path: []string{"id"}, Type: "string"}}, []queryspec.Predicate{pred("name", "eq", `"one"`), pred("id", "eq", `"u1"`)}, nil, []string{"nested-same"}},
		{"null-root-member", map[string]queryspec.Field{"v": {Array: []string{}, Type: "string"}}, []queryspec.Predicate{pred("v", "null", "")}, nil, []string{"root-null"}},
		{"compound-witness", map[string]queryspec.Field{"id": {Array: []string{"owners"}, Path: []string{"id"}, Type: "string"}, "realm": {Array: []string{"owners"}, Path: []string{"realm"}, Type: "string"}}, nil, []string{"id", "realm"}, []string{"compound-same"}},
		{"array-integer-category", map[string]queryspec.Field{"v": {Array: []string{"numbers"}, Type: "integer"}}, []queryspec.Predicate{pred("v", "eq", `9007199254740993`)}, nil, []string{"array-integer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var q queryExpressions
			from, conditions, keys, e := q.witness(source, tc.fields, tc.preds, tc.keys)
			if e != nil {
				t.Fatal(e)
			}
			if len(keys) > 0 {
				conditions = append(conditions, keys[0]+"="+q.param("u1"), keys[1]+"="+q.param("r1"))
			}
			sql, e := q.statement("SELECT DISTINCT b.id FROM " + from + " WHERE " + strings.Join(conditions, " AND ") + " ORDER BY b.id")
			if e != nil {
				t.Fatal(e)
			}
			r := query(sql)
			got := []string{}
			for _, row := range r.Rows {
				var id string
				if json.Unmarshal(row[0], &id) != nil {
					t.Fatal("bad id")
				}
				got = append(got, id)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("want %v got %v", tc.want, got)
			}
		})
	}
	t.Run("exact-sum", func(t *testing.T) {
		var q queryExpressions
		v, _, e := q.value("b.j", queryspec.Field{Path: []string{"v"}, Type: "integer"})
		if e != nil {
			t.Fatal(e)
		}
		sql, e := q.statement("SELECT CAST(sum(CAST(" + v + " AS DECIMAL(38,0))) AS VARCHAR) FROM " + source + " b CROSS JOIN query_parameters p WHERE b.id IN (" + q.param("integer-max") + "," + q.param("integer-exact") + ")")
		if e != nil {
			t.Fatal(e)
		}
		r := query(sql)
		if len(r.Rows) != 1 || string(r.Rows[0][0]) != `"9232379236109516800"` {
			t.Fatal(r.Rows)
		}
	})
	t.Logf("%d shared scalar cases, five correlated witness cases and exact sum; original Iceberg snapshot retained across DELETE/INSERT", len(cases))
}
