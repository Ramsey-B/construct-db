package queryspec

import (
	"encoding/json"
	"testing"
)

func TestJoinedRecordSelectionBinding(t *testing.T) {
	p := Plan{Version: JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"ab"}}
	c := Catalog{Tenant: "t", Collections: map[string]Collection{"a": {Fields: map[string]Field{"a_id": {Type: "string", Path: []string{"id"}}}}, "b": {Fields: map[string]Field{"owner": {Type: "string", Path: []string{"owner"}}}}}, Relations: map[string]Relation{"ab": {Left: "a", Right: "b", Pairs: []Pair{{Left: "a_id", Right: "owner"}}}}}
	cuts := map[string]SelectionCut{"a": {"a-uuid", 1}, "b": {"b-uuid", 2}}
	s, err := NewQueryRecordSelection("t", "b", p, c, cuts, []string{"b1"})
	if err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		ids, ok := s.RecordsForQuery("t", "b", p, c, cuts)
		if ok != want || ok && (len(ids) != 1 || ids[0] != "b1") {
			t.Fatal(ids, ok, want)
		}
	}
	check(true)
	cuts["a"] = SelectionCut{"a-uuid", 3}
	check(false)
	cuts["a"] = SelectionCut{"a-uuid", 1}
	r := c.Relations["ab"]
	r.Pairs = []Pair{{Left: "a_id", Right: "other"}}
	c.Relations["ab"] = r
	check(false)
	r.Pairs = []Pair{{Left: "a_id", Right: "owner"}}
	c.Relations["ab"] = r
	c.Collections["a"].Fields["a_id"] = Field{Type: "string", Path: []string{"changed"}}
	check(false)
	c.Collections["a"].Fields["a_id"] = Field{Type: "string", Path: []string{"id"}}
	p.Predicates = []Predicate{{Side: "a", Field: "a_id", Op: OpEqual, Value: json.RawMessage(`"different"`)}}
	check(false)
	p.Predicates = nil
	check(true)
	if _, ok := s.Records("t", "b", "b-uuid", 2, p, c.Collections["b"].Fields); ok {
		t.Fatal("partial binding authorized joined selection")
	}
	wire, _ := json.Marshal(s)
	var decoded RecordSelection
	_ = json.Unmarshal(wire, &decoded)
	if _, ok := decoded.RecordsForQuery("t", "b", p, c, cuts); ok {
		t.Fatal("serialized authority")
	}
}
