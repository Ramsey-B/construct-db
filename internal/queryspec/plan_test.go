package queryspec

import (
	"reflect"
	"testing"
)

func TestArrayMatchesScope(t *testing.T) {
	const head = `{"version":"join_tree_v1","collection":"c","output":"c","mode":"count","predicates":[{"side":"c","field":"f","op":"exists"}],"array_matches":`
	for _, bad := range []string{"0", "null", "-1", "1.5", `"1"`} {
		if _, e := Decode([]byte(head + bad + "}")); e == nil {
			t.Fatal("invalid count", bad)
		}
	}
	p, e := Decode([]byte(head + "2}"))
	if e != nil || p.ArrayMatches != 2 {
		t.Fatal(p, e)
	}
	fields := map[string]Field{"f": {Array: []string{}}, "g": {Array: []string{"other"}}}
	c := Catalog{Collections: map[string]Collection{"c": {Fields: fields}}}
	if p.ValidateArrayMatches(c) != nil {
		t.Fatal("root array rejected")
	}
	p.Relations = []string{"edge"}
	c.Relations = map[string]Relation{"edge": {Left: "c", Right: "b", Pairs: []Pair{{Left: "g"}}}}
	for _, g := range []Field{{Array: []string{"other"}}, {Array: []string{}, Nested: [][]string{{"n"}}}} {
		fields["g"] = g
		if p.ValidateArrayMatches(c) == nil {
			t.Fatal("ambiguous join accepted", g)
		}
	}
	p.Relations = nil
	fields["f"] = Field{Type: "boolean"}
	if p.ValidateArrayMatches(c) == nil {
		t.Fatal("scalar-only count accepted")
	}
	p.AnyOf = []FilterBranch{{Predicates: p.Predicates}}
	if p.ValidateShape() == nil {
		t.Fatal("overlapping branches accepted")
	}
}

func TestReferencedFields(t *testing.T) {
	p := Plan{Predicates: []Predicate{{Field: "a"}, {Field: "a"}, {Field: "b"}}, GroupBy: []string{"c", "a"}, SumField: "d"}
	got, err := p.ReferencedFields()
	if err != nil || !reflect.DeepEqual(got, []string{"a", "b", "c", "d"}) {
		t.Fatal(got, err)
	}
	p.Predicates = make([]Predicate, 17)
	if _, err = p.ReferencedFields(); err == nil {
		t.Fatal("unbounded predicates")
	}
	p = Plan{GroupBy: make([]string, 5)}
	if _, err = p.ReferencedFields(); err == nil {
		t.Fatal("unbounded grouping")
	}
}

func TestPredicateOperatorContract(t *testing.T) {
	for _, op := range []string{OpNull, OpMissing, OpNotNull} {
		if !NullaryPredicate(op) {
			t.Fatal("value-free operator not recognized", op)
		}
	}
	for _, op := range []string{OpEqual, OpNotEqual, OpGreater, OpLess, OpContains, OpPrefix, "", "sql"} {
		if NullaryPredicate(op) {
			t.Fatal("literal operator treated as value-free", op)
		}
	}
}
