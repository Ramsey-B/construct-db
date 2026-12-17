package collectionapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func followUpTestQuery(field string) Query {
	return Query{Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage(`9007199254740992`)}}}, Collections: []CollectionVersion{{Collection: "things", Generation: 6}}, Limits: queryspec.Limits{Rows: 100, Bytes: 100000}}
}

func TestQuestionFollowUpHTTP(t *testing.T) {
	for _, scenario := range []string{"current", "wide", "drop", "change-number", "previous_snapshot", "missing-policy", "grouped", "missing-field", "invalid-scalar", "source-address", "receipts"} {
		t.Run(scenario, func(t *testing.T) {
			p, id := questionFixture(t)
			prior := followUpTestQuery(id)
			f := &QuestionFollowUp{DataPolicy: "current", Query: prior}
			code, calls := 200, 0
			switch scenario {
			case "wide":
				p.page.NextPath = "more"
			case "previous_snapshot":
				f.DataPolicy = scenario
				code = 422
			case "missing-policy":
				f.DataPolicy = ""
				code = 400
			case "grouped":
				f.Query.Plan.GroupBy = []string{id}
			case "missing-field":
				f.Query.Plan.Predicates[0].Field = "absent"
				code = 409
			case "invalid-scalar":
				f.Query.Plan.Predicates[0].Value = json.RawMessage(`{"bad":true}`)
				code = 400
			case "source-address":
				f.Query.Collections[0].Source = "private-snapshot"
				code = 400
			case "receipts":
				f.Query.Collections[0].After = []After{{RecordID: "record", OperationID: "op"}}
			}
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				var meta QuestionContext
				if json.Unmarshal(body, &meta) != nil || meta.FollowUp == nil || meta.FollowUp.Basis != "all_matching_parents" || meta.FollowUp.Selection.Mode != "records" || !strings.Contains(instructions, "preserve every") {
					t.Fatal("missing explicit selection", string(body))
				}
				if strings.Contains(string(body), "private-snapshot") {
					t.Fatal("physical source leaked")
				}
				plan := meta.FollowUp.Selection
				plan.Mode = "count"
				if scenario == "drop" {
					plan.Predicates = nil
				}
				if scenario == "change-number" {
					plan.Predicates[0].Value = json.RawMessage(`9007199254740993`)
				}
				return queryProposal(plan), nil
			}))
			body, _ := json.Marshal(map[string]any{"question": "How many of those?", "scope": []QuestionScope{{Collection: "things"}}, "follow_up": f})
			w := request(s, "POST", "/v2/questions", string(body), nil)
			if w.Code != code {
				t.Fatalf("status=%d wanted=%d body=%s", w.Code, code, w.Body.String())
			}
			if code != 200 {
				if calls != 0 || p.executions != 0 {
					t.Fatal("invalid context reached model/executor")
				}
				return
			}
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil {
				t.Fatal(w.Body.String())
			}
			if scenario == "grouped" {
				if out.Status != "abstained" || out.Reason != "ambiguous_request" || calls != 0 || p.executions != 0 {
					t.Fatal("missing group guessed", w.Body.String())
				}
				return
			}
			if scenario == "drop" || scenario == "change-number" {
				if out.Status != "abstained" || out.Reason != "invalid_proposal" || p.executions != 0 || out.FollowUp != nil {
					t.Fatal("selection weakened", w.Body.String())
				}
				return
			}
			if out.Status != "answered" || calls != 1 || p.executions != 1 || out.FollowUp == nil || out.FollowUp.DataPolicy != "current" || out.FollowUp.Query.Collections[0].Generation != 7 {
				t.Fatal(w.Body.String())
			}
			if scenario == "receipts" && len(p.query.Collections[0].After) != 1 {
				t.Fatal("receipt lost")
			}
		})
	}
}

func TestFollowUpSelectionGuard(t *testing.T) {
	base := followUpTestQuery("field")
	base.Collections = append(base.Collections, CollectionVersion{Collection: "people", Generation: 1})
	base.Relationships = []RelationshipVersion{{ID: "owners", Revision: 2}}
	base.Plan.Relations = []string{"owners"}
	base.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "things", Field: "state", Op: "eq", Value: json.RawMessage(`"active"`)}}}, {Predicates: []queryspec.Predicate{{Side: "things", Field: "state", Op: "null"}}}}
	base.Collections[0].After = []After{{RecordID: "r", OperationID: "op"}}
	for _, scenario := range []string{"reroot", "add-filter", "reorder-branches", "drop-branch", "change-branch", "drop-relationship", "change-revision", "drop-collection", "drop-receipt"} {
		t.Run(scenario, func(t *testing.T) {
			wire, _ := json.Marshal(base)
			var q Query
			json.Unmarshal(wire, &q)
			want := false
			switch scenario {
			case "reroot":
				q.Plan.Collection, q.Plan.Output = "people", "people"
				want = true
			case "add-filter":
				q.Plan.Predicates = append(q.Plan.Predicates, queryspec.Predicate{Side: "people", Field: "status", Op: "eq", Value: json.RawMessage(`true`)})
				want = true
			case "reorder-branches":
				q.Plan.AnyOf[0], q.Plan.AnyOf[1] = q.Plan.AnyOf[1], q.Plan.AnyOf[0]
				want = true
			case "drop-branch":
				q.Plan.AnyOf = q.Plan.AnyOf[:1]
			case "change-branch":
				q.Plan.AnyOf[0].Predicates[0].Value = json.RawMessage(`"inactive"`)
			case "drop-relationship":
				q.Relationships = nil
			case "change-revision":
				q.Relationships[0].Revision++
			case "drop-collection":
				q.Collections = q.Collections[:1]
			case "drop-receipt":
				q.Collections[0].After = nil
			}
			if got := preservesFollowUp(&QuestionFollowUp{DataPolicy: "current", Query: base}, q); got != want {
				t.Fatalf("got=%t want=%t", got, want)
			}
		})
	}
	if _, ok := followUpPredicateKey(queryspec.Predicate{Side: "things", Field: "field", Op: "eq", Value: json.RawMessage(`1 2`)}); ok {
		t.Fatal("accepted trailing JSON")
	}
}
