package collectionapi

import (
	"context"
	"encoding/json"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestQuestionFieldPhraseFallbackBoundaries(t *testing.T) {
	for _, tc := range []struct{ text, want string }{
		{"quoted cost", "quoted"}, {"order state", "order"}, {"employee identifiers", "identifier"},
		{"x y", ""}, {"quotedCost", ""}, {`$["quoted cost"]`, ""}, {"part.name value", ""}, {"one two three four five", ""},
	} {
		q, ok := questionFieldPhraseFallback(QuestionFieldSearch{QuestionFieldLookup: QuestionFieldLookup{Collection: "opaque", Text: tc.text}})
		if ok != (tc.want != "") || ok && (q.Text != tc.want || q.Collection != "opaque") {
			t.Fatal(tc, q, ok)
		}
	}
	base := QuestionFieldSearch{QuestionFieldLookup: QuestionFieldLookup{Collection: "opaque", Text: "quoted cost"}}
	for _, mode := range []string{"match", "partial", "cursor", "description", "union"} {
		p := base
		switch mode {
		case "match":
			p.FieldIDs = []string{"field"}
		case "partial":
			p.NextPath = "next"
		case "cursor":
			p.AfterPath = "previous"
		case "description":
			p.DescriptionID = "note"
		case "union":
			p.AnyText = []string{"quoted", "cost"}
		}
		if _, ok := questionFieldPhraseFallback(p); ok {
			t.Fatal("changed non-empty or bound lookup", mode)
		}
	}
}

func TestQuestionEmptyPhraseHandoffRecoversWithoutExtraModelCall(t *testing.T) {
	for _, stale := range []bool{false, true} {
		p, id := wideQuestionFixture(t)
		calls := 0
		s := questionServer(t, p.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
			calls++
			var view questionFieldContext
			if json.Unmarshal(b, &view) != nil || len(view.Navigation.Searches) != 4 || view.Navigation.Searches[0].Text != "zz readings" || len(view.Navigation.Searches[0].FieldIDs) != 0 || view.Navigation.Searches[2].Text != "reading" || len(view.Navigation.Searches[2].FieldIDs) == 0 {
				t.Fatal("missing literal/fallback evidence", string(b))
			}
			return queryProposal(wideCountPlan(id)), nil
		}))
		s.catalog = p
		p.changeAfterEmpty = stale
		out, err := s.answerFields(context.Background(), "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}, func(jsonprofile.Collection, string) bool { return false }, 5,
			QuestionFieldLookup{Collection: "things", Text: "zz readings"}, QuestionFieldLookup{Collection: "things", Text: "unknown phrase"})
		if stale {
			if err == nil || calls != 0 || p.executions != 0 {
				t.Fatal("stale empty page escaped", err, calls)
			}
			continue
		}
		if err != nil || out.Status != "answered" || calls != 1 || p.executions != 1 {
			t.Fatal(err, out.Status, out.Reason, calls)
		}
	}
}
