package queryspec

import (
	"encoding/json"
	"testing"
)

func TestTreeDecode(t *testing.T) {
	p := Plan{Version: JoinTreeV1, Collection: "c", Output: "c", Mode: "count", Relations: []string{"r"}, AnyOf: []FilterBranch{{Predicates: []Predicate{{Side: "c", Field: "f", Op: "eq", Value: json.RawMessage(`1`)}}}}}
	b, _ := json.Marshal(p)
	got, err := Decode(b)
	if err != nil || len(got.AnyOf) != 1 {
		t.Fatal(got, err)
	}
	ids, err := p.ReferencedFields()
	if err != nil || len(ids) != 1 || ids[0] != "f" {
		t.Fatal(ids, err)
	}
	for _, raw := range []string{
		`{"version":"join_tree_v1","collection":"c","output":"c","any_of":[{"Predicates":[]}]}`,
		`{"version":"join_tree_v1","collection":"c","output":"c","any_of":[{"predicates":[{"Field":"x"}]}]}`,
		`{"version":"join_tree_v1","collection":"c","output":"c","any_of":[{"predicates":[]}]}`,
		`{"version":"join_tree_v1","collection":"c","output":"c","relations":["r","r"]}`,
		`{"version":"join_tree_v1","collection":"c","output":"c","relation":"r"}`,
		`{"version":"join_tree_v2","collection":"c","output":"c"}`,
		`{"collection":"c","output":"left","relations":["r"]}`,
		`{"version":"join_tree_v1","collection":"c","output":"c","any_of":[{"predicates":[{"side":"c","field":"f","field":"g"}]}]}`,
	} {
		if _, err := Decode([]byte(raw)); err == nil {
			t.Fatal("accepted", raw)
		}
	}
	for _, n := range []int{9, 65} {
		x := p
		x.AnyOf = make([]FilterBranch, n)
		for i := range x.AnyOf {
			x.AnyOf[i] = p.AnyOf[0]
		}
		if x.ValidateShape() == nil {
			t.Fatal("unbounded", n)
		}
	}
	// A bounded number of branches must also respect the aggregate work cap.
	x := p
	x.Predicates = make([]Predicate, 16)
	x.AnyOf = make([]FilterBranch, 4)
	for i := range x.AnyOf {
		x.AnyOf[i].Predicates = make([]Predicate, 12)
	}
	if x.ValidateShape() != nil {
		t.Fatal("64 predicates rejected")
	}
	x.AnyOf[0].Predicates = append(x.AnyOf[0].Predicates, Predicate{})
	if x.ValidateShape() == nil {
		t.Fatal("65 predicates accepted")
	}
}
