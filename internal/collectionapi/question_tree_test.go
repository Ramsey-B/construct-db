package collectionapi

import (
	"encoding/json"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestBindQuestionTree(t *testing.T) {
	in := QuestionRequest{Scope: []QuestionScope{{Collection: "a"}, {Collection: "b"}, {Collection: "c"}}, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
	schemas := map[string]Schema{}
	scopes := map[string]QuestionScope{}
	fields := map[string]map[string]bool{}
	for _, s := range in.Scope {
		schemas[s.Collection] = Schema{Generation: 7}
		scopes[s.Collection] = s
		fields[s.Collection] = map[string]bool{"f": true}
	}
	relations := map[string]QuestionRelation{}
	for _, edge := range []struct{ id, l, r string }{{"ab", "a", "b"}, {"bc", "b", "c"}, {"ca", "c", "a"}} {
		relations[edge.id] = QuestionRelation{ID: edge.id, Revision: 3, Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: edge.l}, Right: schemacatalog.RelationEndpoint{Collection: edge.r}}}
	}
	base := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Relations: []string{"ab", "bc"}, Mode: "count", AnyOf: []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "a", Field: "f", Op: "null", Value: json.RawMessage("null")}}}}}
	q, ok := bindQuestionPlan(&base, in, schemas, scopes, fields, relations, QuestionContext{})
	if !ok || len(q.Collections) != 3 || len(q.Relationships) != 2 || q.Collections[0].Generation != 7 || q.Relationships[0].Revision != 3 || len(q.Plan.AnyOf[0].Predicates[0].Value) != 0 {
		t.Fatal(q, ok)
	}
	for _, edges := range [][]string{{"ab"}, {"ab", "bc", "ca"}, {"unknown"}} {
		p := base
		p.Relations = edges
		if _, ok := bindQuestionPlan(&p, in, schemas, scopes, fields, relations, QuestionContext{}); ok {
			t.Fatal("invalid graph", edges)
		}
	}
	for _, pred := range []queryspec.Predicate{{Side: "d", Field: "f"}, {Side: "a", Field: "unknown"}, {Side: "a", Field: "f", Op: "null", Value: json.RawMessage(`"null"`)}} {
		p := base
		p.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{pred}}}
		if _, ok := bindQuestionPlan(&p, in, schemas, scopes, fields, relations, QuestionContext{}); ok {
			t.Fatal("invalid branch", pred)
		}
	}
}

func TestBindQuestionTreeRejectsImplicitJoinPredicates(t *testing.T) {
	in := QuestionRequest{
		Question: "Which accounts own endpoints?",
		Scope:    []QuestionScope{{Collection: "endpoints"}, {Collection: "accounts"}},
		Limits:   queryspec.Limits{Rows: 10, Bytes: 4096},
	}
	schemas := map[string]Schema{"endpoints": {Generation: 1}, "accounts": {Generation: 1}}
	scopes := map[string]QuestionScope{"endpoints": in.Scope[0], "accounts": in.Scope[1]}
	fields := map[string]map[string]bool{"endpoints": {"owner": true}, "accounts": {"id": true}}
	meta := QuestionContext{Collections: []QuestionCollection{
		{Collection: "endpoints", Fields: []QuestionField{{ID: "owner", Path: `$["owner"]`}}},
		{Collection: "accounts", Fields: []QuestionField{{ID: "id", Path: `$["id"]`}}},
	}}
	relations := map[string]QuestionRelation{"owner-edge": {
		ID: "owner-edge", Revision: 1,
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "endpoints"},
			Right: schemacatalog.RelationEndpoint{Collection: "accounts"},
		},
	}}
	plan := queryspec.Plan{
		Version: queryspec.JoinTreeV1, Collection: "accounts", Output: "accounts", Mode: "records",
		Relations:  []string{"owner-edge"},
		Predicates: []queryspec.Predicate{{Side: "endpoints", Field: "owner", Op: "eq", Value: json.RawMessage(`"$[\"id\"]"`)}},
	}
	if _, ok := bindQuestionPlan(&plan, in, schemas, scopes, fields, relations, meta); ok {
		t.Fatal("field-path literal was accepted as a join predicate")
	}

	// A caller can still deliberately query that exact unusual string value.
	in.Question = `Which endpoints have owner equal to $["id"]?`
	if _, ok := bindQuestionPlan(&plan, in, schemas, scopes, fields, relations, meta); !ok {
		t.Fatal("explicit field-path literal was rejected")
	}
}
