package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestTypedPredicateOperatorSemantics(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	punctuation := `a.b_%' OR 1=1 --`
	for _, tc := range querytest.Predicates() {
		t.Run(tc.Name, func(t *testing.T) {
			var q querySQL
			condition, err := q.predicate("j", tc.Field, tc.Predicate)
			if err != nil {
				t.Fatal(err)
			}
			raw := q.param(tc.Raw)
			statement, err := bindQueryStatement("SELECT coalesce(("+condition+"),false) FROM (SELECT "+raw+"::JSON j)", q.args)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(statement.text, punctuation) {
				t.Fatal("literal interpolated into SQL")
			}
			var got bool
			if err = db.QueryRow(statement.text, statement.args...).Scan(&got); err != nil || got != tc.Want {
				t.Fatal(got, tc.Want, err)
			}
		})
	}
}

func TestTypedPredicateOperatorTypeValidation(t *testing.T) {
	for _, tc := range []struct {
		field QueryField
		pred  QueryPredicate
	}{
		{QueryField{Type: "integer"}, QueryPredicate{Op: "contains", Value: json.RawMessage(`"1"`)}},
		{QueryField{Type: "boolean"}, QueryPredicate{Op: "prefix", Value: json.RawMessage(`"t"`)}},
		{QueryField{Type: "string"}, QueryPredicate{Op: "contains", Value: json.RawMessage(`1`)}},
		{QueryField{Type: "object"}, QueryPredicate{Op: "ne", Value: json.RawMessage(`{}`)}},
		{QueryField{Type: "string"}, QueryPredicate{Op: "not_null", Value: json.RawMessage(`null`)}},
		{QueryField{Type: "integer"}, QueryPredicate{Op: "prefix", Value: json.RawMessage(`1`)}},
		{QueryField{Type: "string"}, QueryPredicate{Op: "gt", Value: json.RawMessage(`"2026-10-18"`)}},
		{QueryField{Type: "string", Format: "iso-date"}, QueryPredicate{Op: "gt", Value: json.RawMessage(`"2026-02-30"`)}},
	} {
		var q querySQL
		if _, err := q.predicate("j", tc.field, tc.pred); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("accepted unsupported operator/type: %+v %+v: %v", tc.field, tc.pred, err)
		}
	}
}

func TestDateFormatContractRejectsDrift(t *testing.T) {
	contract, err := queryspec.NewFieldContract([]QueryField{{Path: []string{"v"}, Type: "string", Format: "iso-date"}})
	if err != nil {
		t.Fatal(err)
	}
	for raw, want := range map[string]bool{
		`{"v":"2024-02-29"}`: true,
		`{"v":"2023-02-29"}`: false,
		`{"v":"not-a-date"}`: false,
		`{}`:                 true,
		`{"v":null}`:         true,
	} {
		got, err := contract.Validate(context.Background(), json.RawMessage(raw))
		if err != nil || got != want {
			t.Fatal(raw, got, want, err)
		}
	}
}
