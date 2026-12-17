package collectionapi

import (
	"context"
	"encoding/json"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestQuestionFieldProgress(t *testing.T) {
	page := func(col, text string, ids ...string) QuestionFieldSearch {
		return QuestionFieldSearch{QuestionFieldLookup: QuestionFieldLookup{Collection: col, Text: text}, FieldIDs: ids}
	}
	tests := []struct {
		name      string
		batches   [][]QuestionFieldSearch
		remaining []int
	}{
		{"stop", [][]QuestionFieldSearch{{page("c", "missing")}, {page("c", "other")}}, []int{1, 0}},
		{"enumerationDoesNotReset", [][]QuestionFieldSearch{{page("c", "missing")}, {page("c", "", "a", "b")}, {page("c", "other")}}, []int{1, 1, 0}},
		{"caseDuplicates", [][]QuestionFieldSearch{{page("c", "missing")}, {page("c", "MISSING")}, {page("c", "other")}}, []int{1, 1, 0}},
		{"targetRecovery", [][]QuestionFieldSearch{{page("c", "missing")}, {page("c", "useful", "a")}, {page("c", "other")}}, []int{1, 2, 1}},
		{"enumeratedTargetRecovery", [][]QuestionFieldSearch{{page("c", "", "a")}, {page("c", "missing")}, {page("c", "useful", "a")}}, []int{2, 1, 2}},
		{"repeatTargetDoesNotReset", [][]QuestionFieldSearch{{page("c", "useful", "a")}, {page("c", "missing")}, {page("c", "use", "a")}, {page("c", "other")}}, []int{2, 1, 1, 0}},
		{"batchOrder1", [][]QuestionFieldSearch{{page("c", "missing"), page("c", "other"), page("c", "useful", "a")}}, []int{2}},
		{"batchOrder2", [][]QuestionFieldSearch{{page("c", "useful", "a"), page("c", "missing"), page("c", "other")}}, []int{2}},
		{"scopedIDs", [][]QuestionFieldSearch{{page("a", "useful", "id")}, {page("a", "missing")}, {page("b", "useful", "id")}}, []int{2, 1, 2}},
		{"emptyContinuation", [][]QuestionFieldSearch{{{QuestionFieldLookup: QuestionFieldLookup{Collection: "c", Text: "x", AfterPath: "issued"}}}}, []int{2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := questionFieldProgress{}
			for i, pages := range tc.batches {
				if got := p.observe(pages); got != tc.remaining[i] {
					t.Fatal(i, got, tc.remaining[i])
				}
			}
		})
	}
}

func TestQuestionEmptyFieldSearchWorkflow(t *testing.T) {
	for _, mode := range []string{"stop", "afterEnumeration", "mixedEnumeration", "batchRecovery", "laterRecovery", "stale", "handoff"} {
		t.Run(mode, func(t *testing.T) {
			p, id := wideQuestionFixture(t)
			calls := 0
			q := func(text string) QuestionFieldLookup { return QuestionFieldLookup{Collection: "things", Text: text} }
			s := questionServer(t, p.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				var meta questionFieldContext
				json.Unmarshal(b, &meta)
				if calls == 1 {
					if mode == "afterEnumeration" {
						return fieldDecision(q("")), nil
					}
					if mode == "batchRecovery" {
						return fieldDecision(q("missingOne"), q("missingTwo"), q("zzReadings")), nil
					}
					if mode == "handoff" {
						t.Fatal("exhausted initial handoff must not call model")
					}
					return fieldDecision(q("missingOne")), nil
				}
				if mode == "batchRecovery" || (mode == "laterRecovery" && calls == 3) {
					if meta.Navigation.EmptySearchesRemaining != 2 {
						t.Fatal("productive search must restore budget")
					}
					return queryProposal(wideCountPlan(id)), nil
				}
				if mode == "laterRecovery" {
					return fieldDecision(q("zzReadings")), nil
				}
				if mode == "afterEnumeration" {
					return fieldDecision(q("missingOne"), q("missingTwo")), nil
				}
				if mode == "mixedEnumeration" {
					return fieldDecision(q("missingTwo"), q("")), nil
				}
				if mode == "stale" {
					p.changeAfterEmpty = true
				}
				if meta.Navigation.EmptySearchesRemaining != 1 {
					t.Fatal("missing budget")
				}
				return fieldDecision(q("missingTwo")), nil
			}))
			s.catalog = p
			if mode == "handoff" {
				out, err := s.answerFields(context.Background(), "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}, func(_ jsonprofile.Collection, _ string) bool { return false }, 5, q("missingOne"), q("missingTwo"))
				if err != nil || out.Reason != "insufficient_context" || calls != 0 || out.FieldNavigation.StopReason != "empty_field_search_budget" {
					t.Fatal(out, err)
				}
				return
			}
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "batchRecovery", "laterRecovery":
				if w.Code != 200 || out.Status != "answered" || p.executions != 1 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "stale":
				if w.Code != 409 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				if w.Code != 200 || out.Reason != "insufficient_context" || calls != 2 || out.Result != nil || p.executions != 0 || out.FieldNavigation.StopReason != "empty_field_search_budget" {
					t.Fatal(w.Code, w.Body.String(), calls)
				}
			}
		})
	}
}
func wideCountPlan(id string) queryspec.Plan {
	return queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "gt", Value: json.RawMessage("10")}}}
}
