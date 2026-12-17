package trino

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestQueryExpressionsRejectInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		field queryspec.Field
		pred  queryspec.Predicate
	}{
		{queryspec.Field{Type: "integer"}, queryspec.Predicate{Op: "contains", Value: json.RawMessage(`"1"`)}},
		{queryspec.Field{Type: "string"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`null`)}},
		{queryspec.Field{Type: "string"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`1`)}},
		{queryspec.Field{Type: "string"}, queryspec.Predicate{Op: "gt", Value: json.RawMessage(`"2026-11-01"`)}},
		{queryspec.Field{Type: "string", Format: "iso-date"}, queryspec.Predicate{Op: "gt", Value: json.RawMessage(`"2026-02-30"`)}},
		{queryspec.Field{Type: "integer"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`9223372036854775808`)}},
		{queryspec.Field{Type: "integer"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`1.0`)}},
		{queryspec.Field{Type: "boolean"}, queryspec.Predicate{Op: "prefix", Value: json.RawMessage(`true`)}},
		{queryspec.Field{Type: "object"}, queryspec.Predicate{Op: "missing"}},
		{queryspec.Field{Type: "string"}, queryspec.Predicate{Op: "null", Value: json.RawMessage(`null`)}},
		{queryspec.Field{Type: "string", Path: []string{"x\x00"}}, queryspec.Predicate{Op: "missing"}},
		{queryspec.Field{Type: "string", Path: []string{strings.Repeat("x", 256)}}, queryspec.Predicate{Op: "missing"}},
		{queryspec.Field{Type: "string", Path: make([]string, 17)}, queryspec.Predicate{Op: "missing"}},
	} {
		var q queryExpressions
		if _, err := q.predicate("b.j", tc.field, tc.pred); !errors.Is(err, queryspec.ErrPlan) {
			t.Fatalf("accepted invalid contract %+v %+v: %v", tc.field, tc.pred, err)
		}
	}
	for _, fields := range []map[string]queryspec.Field{
		{"a": {Array: []string{"a"}, Type: "string"}, "b": {Array: []string{"b"}, Type: "string"}},
		{"a": {Nested: [][]string{{"a"}}, Type: "string"}},
		{"a": {Array: []string{}, Nested: [][]string{{}, {}, {}, {}}, Type: "string"}},
		{},
	} {
		var q queryExpressions
		keys := []string{"a"}
		if _, ok := fields["b"]; ok {
			keys = append(keys, "b")
		}
		if _, _, _, err := q.witness("source", fields, nil, keys); !errors.Is(err, queryspec.ErrPlan) {
			t.Fatal("invalid ancestry accepted", err)
		}
	}
}

func TestQueryExpressionsBinding(t *testing.T) {
	var q queryExpressions
	attack := `'); DROP TABLE records; --`
	b, _ := json.Marshal(attack)
	condition, err := q.predicate("b.j", queryspec.Field{Path: []string{attack}, Type: "string"}, queryspec.Predicate{Op: "eq", Value: b})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(condition, attack) {
		t.Fatal("value/path entered expression")
	}
	sql, err := q.statement("SELECT " + condition + " FROM source b CROSS JOIN query_parameters p")
	if err != nil || strings.Contains(sql, attack) || !strings.HasPrefix(sql, "EXECUTE IMMEDIATE ") {
		t.Fatal(sql, err)
	}
	if strings.Count(sql, "CAST(? AS VARCHAR)") != 2 {
		t.Fatal("values are not independently bound", sql)
	}
	q.parameters = []any{float64(9007199254740993)}
	if _, err = q.statement("SELECT 1"); !errors.Is(err, queryspec.ErrPlan) {
		t.Fatal("floating point parameter accepted")
	}
}
