package records

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
)

func fieldsByPath(t *testing.T, s *Store, tenant string) map[string]Field {
	t.Helper()
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: tenant, Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]Field{}
	for _, f := range cat.Fields {
		out[f.Path] = f
	}
	return out
}
func leaf(f Field, op, value string) *Predicate {
	p := &Predicate{FieldID: f.FieldID, Op: op}
	if value != "" {
		p.Value = json.RawMessage(value)
	}
	return p
}
func planCount(p *Predicate) Plan {
	return Plan{PlanVersion: 1, TenantID: "t", Where: p, Aggregate: &Aggregate{Op: "record_count"}}
}
func countPlan(t *testing.T, s *Store, p Plan, want int64) {
	t.Helper()
	out, err := s.ExecuteQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if out.Count == nil || *out.Count != want {
		t.Fatalf("got %+v want %d", out, want)
	}
}

func TestQueryArrayScopesAndCardinality(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "split", `{"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	put(t, s, "t", "same", `{"groups":[{"name":"Finance","role":"Admin"},{"name":"Finance","role":"Admin"}]}`)
	put(t, s, "t", "empty", `{"groups":[]}`)
	put(t, s, "t", "null", `{"groups":null}`)
	put(t, s, "t", "absent", `{}`)
	put(t, s, "other", "hidden", `{"groups":[{"name":"Finance","role":"Admin"}]}`)
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t", Query: "role"})
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]Field{}
	for _, f := range cat.Fields {
		fields[f.Path] = f
	}
	array := fields[`$["groups"]`]
	name := fields[`$["groups"][*]["name"]`]
	role := fields[`$["groups"][*]["role"]`]
	if array.FieldID == "" || name.ParentArrayID != array.FieldID || role.ParentArrayID != array.FieldID {
		t.Fatalf("array group not expanded: %+v", cat)
	}
	match := &Predicate{And: []*Predicate{leaf(name, "eq", `"Finance"`), leaf(role, "eq", `"Admin"`)}}
	correlated := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}
	countPlan(t, s, planCount(correlated), 1)
	independent := &Predicate{And: []*Predicate{{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(name, "eq", `"Finance"`)}}, {ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(role, "eq", `"Admin"`)}}}}
	countPlan(t, s, planCount(independent), 2)
	elements := planCount(nil)
	elements.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: array.FieldID, Where: match}
	countPlan(t, s, elements, 2)
	countPlan(t, s, planCount(leaf(array, "array_is_empty", "")), 1)
	countPlan(t, s, planCount(leaf(array, "is_null", "")), 1)
	countPlan(t, s, planCount(leaf(array, "missing", "")), 1)
	countPlan(t, s, planCount(&Predicate{ArrayNone: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}), 2)
	countPlan(t, s, planCount(&Predicate{Not: correlated}), 4)
	countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: &Predicate{Not: match}}}), 1)
	_, err = s.ValidateQuery(context.Background(), planCount(leaf(role, "eq", `"Admin"`)))
	assertCode(t, err, "invalid_array_scope")
	nested := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: correlated}}
	_, err = s.ValidateQuery(context.Background(), planCount(nested))
	assertCode(t, err, "unsupported_operation")
}

func TestScalarFiltersPrimitivesAndExactNumbers(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"n":9007199254740993,"text":"x' OR true --","flag":true,"tags":["one","two",null],"a/b~c":{"x.y":2}}`)
	put(t, s, "t", "b", `{"n":9007199254740992,"text":"other","flag":false,"tags":["two"]}`)
	put(t, s, "t", "c", `{"n":"9007199254740993"}`)
	f := fieldsByPath(t, s, "t")
	countPlan(t, s, planCount(leaf(f[`$["n"]`], "eq", `9007199254740993`)), 1)
	countPlan(t, s, planCount(leaf(f[`$["n"]`], "gt", `9007199254740992`)), 1)
	countPlan(t, s, planCount(leaf(f[`$["text"]`], "eq", `"x' OR true --"`)), 1)
	countPlan(t, s, planCount(leaf(f[`$["flag"]`], "eq", `true`)), 1)
	countPlan(t, s, planCount(leaf(f[`$["a/b~c"]["x.y"]`], "eq", `2`)), 1)
	tag := f[`$["tags"][*]`]
	array := f[`$["tags"]`]
	countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(tag, "eq", `"two"`)}}), 2)
	_, err := s.ValidateQuery(context.Background(), planCount(leaf(f[`$["n"]`], "eq", `0.0000000000000000001`)))
	assertCode(t, err, "unsupported_numeric_range")
	put(t, s, "t", "too-large", `{"n":1e10000}`)
	f = fieldsByPath(t, s, "t")
	_, err = s.ValidateQuery(context.Background(), planCount(leaf(f[`$["n"]`], "eq", `1`)))
	assertCode(t, err, "unsupported_numeric_range")
}

func TestCatalogMutationSnapshotAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "a", `{"os":"Windows","extra":1}`)
	put(t, s, "t", "b", `{"os":"Windows","extra":2}`)
	before, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if before.RecordCount != 2 || !before.Complete {
		t.Fatal(before)
	}
	f := fieldsByPath(t, s, "t")
	osField := f[`$["os"]`]
	if osField.RecordCount != 2 || osField.Types["string"] != 2 {
		t.Fatal(osField)
	}
	validated, err := s.ValidateQuery(context.Background(), planCount(leaf(osField, "eq", `"Windows"`)))
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "a", `{"os":"macOS"}`)
	_, err = s.ExecuteQuery(context.Background(), validated.Plan)
	assertCode(t, err, "stale_snapshot")
	countPlan(t, s, planCount(leaf(osField, "eq", `"Windows"`)), 1)
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "b"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	f = fieldsByPath(t, s, "t")
	if _, ok := f[`$["extra"]`]; ok {
		t.Fatal("deleted field remains in current catalog")
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	countPlan(t, s, planCount(nil), 1)
	// Simulate a milestone-one volume: profile tables need reconstruction.
	if _, err = s.db.Exec("DELETE FROM catalog_fields; DELETE FROM record_profiles; DELETE FROM schema_cohorts"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	f = fieldsByPath(t, s, "t")
	if f[`$["os"]`].RecordCount != 1 {
		t.Fatal("backfill did not reconstruct current statistics")
	}
}

func TestQueryBudgetsRejectionsAndProjection(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "b", `{"x":1}`)
	put(t, s, "t", "a", `{"x":2}`)
	p := Plan{PlanVersion: 1, TenantID: "t", Limits: Limits{MaxRows: 1}}
	out, err := s.ExecuteQuery(context.Background(), p)
	if err != nil || len(out.Records) != 1 || out.Records[0].RecordID != "a" || !out.Truncated {
		t.Fatalf("%+v %v", out, err)
	}
	p.Limits.MaxScanBytes = 1
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	foreign := put(t, s, "other", "a", `{"secret":"x"}`)
	_ = foreign
	fields := fieldsByPath(t, s, "other")
	_, err = s.ValidateQuery(context.Background(), planCount(leaf(fields[`$["secret"]`], "eq", `"x"`)))
	assertCode(t, err, "unknown_field")
	_, err = s.ValidateQuery(context.Background(), planCount(&Predicate{And: []*Predicate{}}))
	assertCode(t, err, "invalid_plan")
	_, err = s.ValidateQuery(context.Background(), Plan{PlanVersion: 1, TenantID: "t", Aggregate: &Aggregate{Op: "arbitrary_sql"}})
	assertCode(t, err, "unsupported_operation")
}
