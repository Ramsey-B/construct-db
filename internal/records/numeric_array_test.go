package records

import (
	"context"
	"strings"
	"testing"
)

func TestNumericArrayZippedDomainsAndScopes(t *testing.T) {
	s := newStore(t)
	// Entire arrays without numbers have no companion, whereas mixed arrays
	// have explicit null slots. Neither case may drop or shift payload elements.
	for id, raw := range map[string]string{
		"mixed":      `{"a/b~":[{},null,{"n":0.123456789123456781,"tag":"yes"},{"n":0.123456789123456782,"tag":"no"},{"n":0.123456789123456782,"tag":"yes"},{"n":0.123456789123456782,"tag":"yes"},{"n":"0.123456789123456782"},{"n":null}],"other":[1,2],"root":1}`,
		"no-numbers": `{"a/b~":[{"n":"x"},{"n":null},{}],"other":[3],"root":1}`,
		"empty":      `{"a/b~":[],"other":[]}`,
		"null":       `{"a/b~":null}`,
		"missing":    `{}`,
		"nonarray":   `{"a/b~":{"n":7}}`,
	} {
		put(t, s, "t", id, raw)
	}
	put(t, s, "other", "mixed", `{"a/b~":[{"n":0.123456789123456782,"tag":"yes"}]}`)
	archive(t, s, maintenanceConfig(t))
	n, array := groupFields(t, s, `$["a/b~"][*]["n"]`)
	tag := Field{FieldID: fieldID("t", n.CohortID, `$["a/b~"][*]["tag"]`)}
	other, otherArray := groupFields(t, s, `$["other"][*]`)
	root, _ := groupFields(t, s, `$["root"]`)
	match := &Predicate{And: []*Predicate{leaf(n, "eq", "0.123456789123456782"), leaf(tag, "eq", `"yes"`)}}
	any := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}
	for _, tc := range []struct {
		where *Predicate
		count int64
	}{
		{any, 1},
		{&Predicate{ArrayNone: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}, 2},
		{&Predicate{Not: any}, 5},
	} {
		if out := compareReadRoutes(t, s, planCount(tc.where)); *out.Count != tc.count {
			t.Fatalf("wrong quantified count: %+v", out)
		}
	}
	p := planCount(&Predicate{And: []*Predicate{
		any, leaf(root, "eq", "1"),
		{ArrayNone: &ArrayPredicate{ArrayFieldID: otherArray.FieldID, Where: leaf(other, "gte", "3")}},
	}})
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: otherArray.FieldID, Where: leaf(other, "gt", "1")}
	if out := compareReadRoutes(t, s, p); *out.Count != 1 || out.EstimatedArrayElements != 17 {
		t.Fatalf("array scopes crossed or work undercounted: %+v", out)
	}
	p.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: array.FieldID, GroupFieldID: n.FieldID, Where: match}
	groupPlan(t, s, p, map[string]int64{"number:123456789123456782e-18": 2})
	compareReadRoutes(t, s, p)
	p.Where = nil
	p.Aggregate.Where = nil
	groupPlan(t, s, p, map[string]int64{
		"missing:": 3, "null:null": 2, `string:"x"`: 1,
		`string:"0.123456789123456782"`: 1,
		"number:123456789123456781e-18": 1, "number:123456789123456782e-18": 3,
	})
	compareReadRoutes(t, s, p)
	// Compile-time regression guard: no repeated ordinal lookup; no additional
	// companion expansion for scopes that only compare strings.
	_, sql, _, err := s.prepareQuery(context.Background(), planCount(any))
	if err != nil || !strings.Contains(sql, "unnest(") || strings.Contains(sql, "|| elem") {
		t.Fatalf("numeric scope did not use zipped expansion: %s (%v)", sql, err)
	}
	textOnly := planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(tag, "eq", `"yes"`)}})
	_, sql, _, err = s.prepareQuery(context.Background(), textOnly)
	if err != nil || strings.Contains(sql, "unnest(") || !strings.Contains(sql, "json_each(") {
		t.Fatalf("text-only scope unexpectedly expanded companion: %s (%v)", sql, err)
	}
}

func TestNumericArrayLargeExecutionAndBudgets(t *testing.T) {
	s := newStore(t)
	const size = 20000
	// Keep each record inside the existing 1 MiB write limit.
	put(t, s, "bench", "a", numericArrayFixture(size/2))
	put(t, s, "bench", "b", numericArrayFixture(size/2))
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "bench", Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	p := numericArrayPlan(cat.Fields)
	archive(t, s, maintenanceConfig(t))
	if out := compareReadRoutes(t, s, p); *out.Count != size/4 || out.EstimatedArrayElements != size {
		t.Fatal(out)
	}
	p.Limits.MaxArrayElements = size - 1
	_, err = s.ExecuteQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxArrayElements = size
	// Two separately quantified uses still charge two expansions, before filtering.
	p.Where = &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: p.Aggregate.ArrayFieldID, Where: p.Aggregate.Where}}
	_, err = s.ExecuteQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxArrayElements = 2 * size
	if out := compareReadRoutes(t, s, p); *out.Count != size/4 || out.EstimatedArrayElements != 2*size {
		t.Fatal(out)
	}
}
