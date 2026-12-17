package lakerecords

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestQueryShapeValidation(t *testing.T) {
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	cat := queryUnitCatalog()
	cat.Collections["c"].Fields["nested"] = QueryField{Array: []string{"a"}, Nested: [][]string{{"b"}}, Path: []string{"v"}, Type: "string"}
	cat.Collections["c"].Fields["sibling"] = QueryField{Array: []string{"a"}, Nested: [][]string{{"other"}}, Path: []string{"v"}, Type: "string"}
	cat.Collections["c"].Fields["bad"] = QueryField{Nested: [][]string{{"b"}}, Path: []string{"v"}, Type: "string"}
	cat.Collections["c"].Fields["deep"] = QueryField{Array: []string{}, Nested: [][]string{{}, {}, {}, {}}, Type: "string"}
	base := QueryPlan{Collection: "c", Output: "left", Mode: "count"}
	for _, ids := range [][]string{{"nested", "sibling"}, {"bad"}, {"deep"}} {
		p := base
		for _, id := range ids {
			p.Predicates = append(p.Predicates, QueryPredicate{Side: "left", Field: id, Op: "eq", Value: json.RawMessage(`"x"`)})
		}
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 4096}); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("accepted invalid array shape %v: %v", ids, err)
		}
	}
	for _, ids := range [][]string{{"n", "n"}, {"missing"}, {"nested"}, {"n", "x", "n", "x", "n"}} {
		p := base
		p.GroupBy = ids
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 4096}); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("accepted invalid grouping %v: %v", ids, err)
		}
	}
	p := base
	p.GroupBy = []string{"n"}
	p.Mode = "records"
	if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 4096}); !errors.Is(err, ErrQueryPlan) {
		t.Fatal("record grouping accepted")
	}
	for _, wire := range []string{`{"Group_by":["n"]}`, `{"group_by":[1]}`, `{"group_by":["n"],"group_by":["x"]}`} {
		if _, err := DecodeQueryPlan([]byte(wire)); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("invalid group wire accepted %s", wire)
		}
	}
}
