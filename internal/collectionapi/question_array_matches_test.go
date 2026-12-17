package collectionapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestQuestionArrayMatches(t *testing.T) {
	for text, want := range map[string]int64{
		"a single item with both predicates": 0, "at least one child matching both": 0,
		"exactly one member with both predicates": 1, "only two entries where x matches": 2,
		"exactly 71 items having y": 71, "price is exactly 2": 0,
		"exactly one member with x and exactly 2 lines with y": -1,
		"exactly 0 entries with x":                             -1,
	} {
		if got := questionArrayMatches(text, nil); got != want {
			t.Errorf("%q: %d, want %d", text, got, want)
		}
	}
	f := &QuestionFollowUp{Query: Query{Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Output: "c", ArrayMatches: 1}}}
	if questionArrayMatches("show those records", followUpContext(f)) != 1 {
		t.Fatal("lost exact selection")
	}
	q := f.Query
	q.Plan.ArrayMatches = 0
	if preservesFollowUp(f, q) {
		t.Fatal("accepted weakened selection")
	}
}

func TestMemberSelectionRequiresNamedArray(t *testing.T) {
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "books", Fields: []QuestionField{
		{ID: "a", Path: `$["pages"][]["signed"]`}, {ID: "b", Path: `$["pages"][]["stamped"]`},
		{ID: "c", Path: `$["inserts"][]["stamped"]`},
	}}}}
	for _, tc := range []struct {
		clause string
		n      queryspec.MatchCount
	}{{"a single page", 0}, {"exactly one page", 1}, {"only two pages", 2}} {
		text := "List books with " + tc.clause + " with both signed and stamped."
		wire, _ := json.Marshal(map[string]string{"question": text})
		if !strings.Contains(string(compactRequirementDraftBody(wire)), "at least one") {
			t.Fatal("missing planner selection", text)
		}
		for _, ids := range [][]string{{"a", "b"}, {"a"}, {"a", "c"}, {"c"}} {
			p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "books", Output: "books", Mode: "records"}
			for _, id := range ids {
				p.Predicates = append(p.Predicates, queryspec.Predicate{Side: "books", Field: id})
			}
			ok := applyMemberSelection(&p, QuestionRequest{Question: text}, meta)
			if ok != (len(ids) == 2 && ids[1] == "b") || ok && p.ArrayMatches != tc.n {
				t.Fatal(text, ids, p)
			}
		}
	}
}

func TestAdjectiveSelectsMemberBoolean(t *testing.T) {
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "vendors", Fields: []QuestionField{
		{ID: "child", Path: `$["contacts"][]["verified"]`, Types: map[string]int64{"boolean": 5}},
		{ID: "parent", Path: `$["verified"]`, Types: map[string]int64{"boolean": 1}},
	}}}}
	for text, want := range map[string]string{
		"Count vendors with a verified contact":                "child",
		"Count verified vendors":                               "parent",
		"Count vendors with unverified contacts":               "child",
		"Count vendors without verified contacts":              "",
		"Count vendors with verified contacts or large orders": "",
	} {
		preds := explicitBooleanPredicates(text, meta)
		if want == "" && len(preds) != 0 || want != "" && (len(preds) != 1 || preds[0].Field != want || (string(preds[0].Value) == "false") != strings.Contains(text, "unverified")) {
			t.Errorf("%q: %+v", text, preds)
		}
	}
}

func TestQuestionArrayCountSurvivesRebind(t *testing.T) {
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}, Slice: "one", Snapshot: "private-snapshot"}, jsonprofile.DefaultLimits())
	if err := p.Observe([]byte(`{"parts":[{"color":"red"}]}`)); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int64{0, 1, 2} {
		ports, _ := questionFixture(t)
		ports.page.Fields = p.Summary().Fields
		var id string
		for _, f := range ports.page.Fields {
			if f.Path == `$["parts"][]["color"]` {
				id = f.ID
			}
		}
		if id == "" {
			t.Fatal("no color field")
		}
		s := questionServer(t, ports, proposalFunc(func(_ context.Context, _ string, body []byte, schema map[string]any) ([]byte, error) {
			if !strings.Contains(string(body), "at least one part with color red") {
				t.Fatal("missing witness task")
			}

			return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", ArrayMatches: queryspec.MatchCount(n), Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "eq", Value: json.RawMessage(`"red"`)}}}), nil
		}))
		w := request(s, "POST", "/v2/questions", strings.Replace(questionBody, "How many things?", "How many things have exactly one part with color red?", 1), nil)
		if n != 2 {
			if ports.executions != 1 || ports.query.Plan.ArrayMatches != 1 {
				t.Fatal("lost count on refresh", w.Body.String())
			}
		} else if ports.executions != 0 {
			t.Fatalf("accepted incorrect count %d", n)
		}
	}
}
