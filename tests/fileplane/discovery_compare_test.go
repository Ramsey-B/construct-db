package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type comparedTestProvider struct {
	discoveryTestProvider
	fields  func(context.Context, string, []DiscoveryFeedback) ([]byte, error)
	compare func(context.Context, string, ComparisonContext) ([]byte, error)
}

func (p comparedTestProvider) RequiredFields(c context.Context, q string, f []DiscoveryFeedback) ([]byte, error) {
	return p.fields(c, q, f)
}
func (p comparedTestProvider) Compare(c context.Context, q string, x ComparisonContext) ([]byte, error) {
	return p.compare(c, q, x)
}

func TestComparedDiscoveryParsing(t *testing.T) {
	for _, tc := range []struct {
		path, name string
		ok         bool
	}{
		{`$["loans"][]["title"]`, "title", true},
		{`$["requestedTitle"]`, "requestedTitle", true},
		{`$["literal.dot"]`, "literal.dot", true},
		{`$["quote\"key"]`, `quote"key`, true},
		{`$["雪"][]`, "雪", true},
		{`$["unfinished]`, "", false},
		{`$.title`, "", false},
	} {
		name, ok := catalogLeafName(tc.path)
		if name != tc.name || ok != tc.ok {
			t.Errorf("%q: %q %v", tc.path, name, ok)
		}
	}
	terms, e := requiredFieldTerms([]string{"trackingCode", "serviceLevel"})
	if e != nil || !reflect.DeepEqual(terms, []string{"code", "level", "service", "tracking"}) {
		t.Fatal(terms, e)
	}
	for _, names := range [][]string{nil, {""}, {"title", "TITLE"}, {strings.Repeat("x", 65)}, {"a", "b", "c", "d", "e"}, {"\xff"}, {"."}} {
		if _, e := requiredFieldTerms(names); e == nil {
			t.Errorf("accepted invalid names %q", names)
		}
	}
	for _, raw := range []string{
		`{"status":"search","status":"abstained","fields":[]}`,
		`{"status":"search","fields":[],"sql":"select 1"}`,
		`{"status":"search","fields":[]} {}`,
		strings.Repeat(" ", 8193),
		"\xff",
	} {
		var p RequiredFieldProbe
		if decodeCompared([]byte(raw), &p) == nil {
			t.Errorf("accepted invalid envelope")
		}
	}
}

func TestCollectionIntentBinding(t *testing.T) {
	c := ComparisonContext{Candidates: []string{"a"}, Relationships: []CollectionRelation{{ID: "r", Left: "a", Right: "b"}}, Fields: map[string][]jsonprofile.Field{"a": {{ID: "f", Path: `$["items"][]["title"]`}}}}
	question := "Return related records with title Tides"
	intent := CollectionIntent{Status: "ready", OutputRequest: "related records", FilterCollection: "a", OutputCollection: "b", Relation: "r", Operation: "records", Predicates: []CollectionPredicate{{Field: "f", Value: "Tides"}}}
	for _, tc := range []struct{ collection, operation, result string }{{"b", "records", "right_records"}, {"a", "records", "left_records"}, {"b", "count", "right_count"}, {"a", "count", "left_count"}} {
		x := intent
		x.OutputCollection = tc.collection
		x.Operation = tc.operation
		_, q, e := bindCollectionIntent(question, c, x)
		if e != nil || q.Result != tc.result {
			t.Fatal(q, e)
		}
	}
	for _, mutate := range []func(*CollectionIntent){
		func(x *CollectionIntent) { x.OutputCollection = "foreign" },
		func(x *CollectionIntent) { x.FilterCollection = "foreign" },
		func(x *CollectionIntent) { x.Relation = "foreign" },
		func(x *CollectionIntent) { x.OutputRequest = "invented quote" },
		func(x *CollectionIntent) { x.Operation = "sum" },
		func(x *CollectionIntent) { x.Status = "other" },
	} {
		x := intent
		mutate(&x)
		if _, _, e := bindCollectionIntent(question, c, x); e == nil {
			t.Fatal("invalid binding accepted", x)
		}
	}
	c.Candidates = append(c.Candidates, "distractor")
	c.Fields["distractor"] = []jsonprofile.Field{{ID: "g", Path: `$["requestedTitle"]`}}
	if _, _, e := bindCollectionIntent(question, c, intent); e != nil {
		t.Fatal("distinguishable candidate", e)
	}
	c.Fields["distractor"] = c.Fields["a"]
	if _, _, e := bindCollectionIntent(question, c, intent); !errors.Is(e, ErrDiscoveryAmbiguous) {
		t.Fatal("identical path candidates must not be ranked away", e)
	}
	c.Candidates = []string{"a"}
	c.Relationships = append(c.Relationships, CollectionRelation{ID: "other-role", Left: "a", Right: "b"})
	if _, _, e := bindCollectionIntent(question, c, intent); !errors.Is(e, ErrDiscoveryAmbiguous) {
		t.Fatal("ambiguous role", e)
	}
	// Legacy side enums are not accepted in the new model envelope.
	raw, _ := json.Marshal(map[string]any{"status": "ready", "result": "left_records"})
	if decodeCompared(raw, &CollectionIntent{}) == nil {
		t.Fatal("legacy side enum accepted")
	}
}
