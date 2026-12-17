package planner

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"jsonstorage/internal/records"
)

// Frozen synthetic development fixture, not a held-out production benchmark.
// Deliberately distinguish parent counts, element counts, and exact decimals.
var modelFixtureRecords = []string{
	`{"enabled":true,"platform":"Windows","amount":0.123456789123456781,"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`,
	`{"enabled":false,"platform":"Linux","amount":0.123456789123456782,"groups":[{"name":"Finance","role":"Admin"},{"name":"Finance","role":"Admin"}]}`,
	`{"enabled":true,"platform":"Windows","amount":0.123456789123456783,"groups":[{"name":"Other","role":"User"}]}`,
}

func modelEvaluationFixture(t *testing.T) (*records.Store, []EvaluationCase, []Candidate) {
	t.Helper()
	s, err := records.Open(filepath.Join(t.TempDir(), "catalog.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	for i, raw := range modelFixtureRecords {
		write(t, s, string(rune('a'+i)), raw)
	}
	cat, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: "tenant"})
	if err != nil {
		t.Fatal(err)
	}
	in, err := makeContext(request(), cat)
	if err != nil {
		t.Fatal(err)
	}
	f := ids(in)
	for _, path := range []string{`$["enabled"]`, `$["platform"]`, `$["amount"]`, `$["groups"]`, `$["groups"][*]["name"]`, `$["groups"][*]["role"]`} {
		if f[path] == "" {
			t.Fatalf("missing fixture field %s", path)
		}
	}
	cmp := func(path, op, value string) *records.Predicate {
		return &records.Predicate{FieldID: f[path], Op: op, Value: json.RawMessage(value)}
	}
	count := func(p *records.Predicate) Query {
		return Query{Where: p, Aggregate: &records.Aggregate{Op: "record_count"}}
	}
	caseOf := func(id, question string, q Query, n int64) EvaluationCase {
		return EvaluationCase{ID: id, Request: Request{TenantID: "tenant", Question: question}, Expected: &q, ExpectedCount: &n}
	}
	admin := cmp(`$["groups"][*]["role"]`, "eq", `"Admin"`)
	cases := []EvaluationCase{
		caseOf("all-records", "Count all records without any filter.", count(nil), 3),
		caseOf("boolean", "How many records have enabled equal to true?", count(cmp(`$["enabled"]`, "eq", `true`)), 2),
		caseOf("string", "How many records have platform exactly Windows?", count(cmp(`$["platform"]`, "eq", `"Windows"`)), 2),
		caseOf("same-element", "How many records have at least one groups element with name Finance and role Admin on that same element?", pair(in, false), 1),
		caseOf("independent-elements", "How many records have a groups element with name Finance and a groups element with role Admin? They may be different elements.", pair(in, true), 2),
		caseOf("element-count-duplicates", "How many groups elements have role Admin across all records? Count duplicate elements separately, not parent records.", Query{Aggregate: &records.Aggregate{Op: "element_count", ArrayFieldID: f[`$["groups"]`], Where: admin}}, 3),
		caseOf("array-none", "How many records have a groups array with no element whose role is Admin? Require groups to be an actual array.", count(&records.Predicate{ArrayNone: &records.ArrayPredicate{ArrayFieldID: f[`$["groups"]`], Where: admin}}), 1),
		caseOf("array-length", "How many records have a groups array containing more than one element?", count(cmp(`$["groups"]`, "array_length_gt", `1`)), 2),
		caseOf("exact-decimal", "How many records have amount greater than or equal to exactly 0.123456789123456782?", count(cmp(`$["amount"]`, "gte", `0.123456789123456782`)), 2),
		{ID: "unsupported-sum", Request: Request{TenantID: "tenant", Question: "What is the sum of amount across all records?"}, Abstention: "unsupported_request"},
		{ID: "missing-field", Request: Request{TenantID: "tenant", Question: "How many records have serialNumber exactly ABC123?"}, Abstention: "insufficient_context"},
		{ID: "ambiguous-meaning", Request: Request{TenantID: "tenant", Question: "How many records are secure?"}, Abstention: "ambiguous_request"},
	}
	return s, cases, in.Fields
}

func TestModelEvaluationGoldenFixture(t *testing.T) {
	s, cases, _ := modelEvaluationFixture(t)
	for _, c := range cases {
		if c.Expected == nil {
			continue
		}
		out, err := s.ExecuteQuery(context.Background(), records.Plan{PlanVersion: 1, TenantID: "tenant", Where: c.Expected.Where, Aggregate: c.Expected.Aggregate})
		if err != nil || out.Count == nil || *out.Count != *c.ExpectedCount {
			t.Fatalf("%s: golden count mismatch: %v", c.ID, err)
		}
	}
}
