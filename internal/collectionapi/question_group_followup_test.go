package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestGroupFollowUpKeys(t *testing.T) {
	for _, tc := range []struct {
		kind, state, value, op string
		valid                  bool
	}{
		{"string", "value", `""`, "eq", true},
		{"string", "value", `"x' OR true --"`, "eq", true},
		{"integer", "value", `9007199254740993`, "eq", true},
		{"integer", "value", `-9223372036854775808`, "eq", true},
		{"boolean", "value", `false`, "eq", true},
		{"string", "null", `null`, "null", true},
		{"integer", "missing", `null`, "missing", true},
		{"boolean", "missing", `true`, "", false},
		{"string", "value", `null`, "", false},
		{"integer", "value", `9223372036854775808`, "", false},
		{"integer", "value", `1.0`, "", false},
		{"integer", "value", `1e3`, "", false},
		{"integer", "value", `"1"`, "", false},
		{"string", "value", `true`, "", false},
		{"boolean", "value", `"false"`, "", false},
		{"string", "value", `{}`, "", false},
		{"string", "value", `1 2`, "", false},
		{"float", "null", `null`, "", false},
		{"string", "unknown", `"x"`, "", false},
	} {
		t.Run(tc.kind+tc.state+tc.value, func(t *testing.T) {
			q := followUpTestQuery("prior")
			q.Plan.GroupBy = []string{"group"}
			q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "things", Field: "p", Op: "null"}}}}
			f := &QuestionFollowUp{DataPolicy: "current", Query: q, GroupKeys: []QuestionGroupKey{{Type: tc.kind, State: tc.state, Value: json.RawMessage(tc.value)}}}
			before, _ := json.Marshal(f)
			out, err := resolveGroupFollowUp("tenant", f)
			if !tc.valid {
				if !errors.Is(err, ErrInvalid) {
					t.Fatal(out, err)
				}
				return
			}
			if err != nil || out.Query.Plan.Mode != "records" || len(out.Query.Plan.GroupBy) != 0 || len(out.GroupKeys) != 0 || len(out.Query.Plan.Predicates) != 2 || !reflect.DeepEqual(out.Query.Plan.AnyOf, q.Plan.AnyOf) || !preservesFollowUp(&QuestionFollowUp{Query: q}, out.Query) {
				t.Fatal(out, err)
			}
			p := out.Query.Plan.Predicates[1]
			if p.Op != tc.op || (p.Op == "eq" && string(p.Value) != tc.value) {
				t.Fatal("key changed", p)
			}
			after, _ := json.Marshal(f)
			if string(before) != string(after) {
				t.Fatal("caller context mutated")
			}
			weakened := out.Query
			weakened.Plan.Predicates = weakened.Plan.Predicates[:1]
			if preservesFollowUp(out, weakened) {
				t.Fatal("selected group can be dropped")
			}
		})
	}
}

func TestGroupFollowUpBounds(t *testing.T) {
	base := followUpTestQuery("prior")
	base.Plan.GroupBy = []string{"group"}
	key := QuestionGroupKey{Type: "string", State: "value", Value: json.RawMessage(`"a"`)}
	for _, scenario := range []string{"missing", "arity", "ungrouped", "duplicate", "too-many", "mode", "budget", "dedup"} {
		t.Run(scenario, func(t *testing.T) {
			f := &QuestionFollowUp{DataPolicy: "current", Query: base, GroupKeys: []QuestionGroupKey{key}}
			want := ErrInvalid
			switch scenario {
			case "missing":
				f.GroupKeys = nil
				want = errFollowUpGroupRequired
			case "arity":
				f.GroupKeys = append(f.GroupKeys, key)
			case "ungrouped":
				f.Query.Plan.GroupBy = nil
			case "duplicate":
				f.Query.Plan.GroupBy = []string{"group", "group"}
				f.GroupKeys = append(f.GroupKeys, key)
			case "too-many":
				f.Query.Plan.GroupBy = []string{"a", "b", "c", "d", "e"}
			case "mode":
				f.Query.Plan.Mode = "records"
			case "budget":
				f.Query.Plan.Predicates = make([]queryspec.Predicate, 16)
				for i := range f.Query.Plan.Predicates {
					f.Query.Plan.Predicates[i] = base.Plan.Predicates[0]
				}
				want = ErrBudget
			case "dedup":
				p, _ := key.predicate("things", "group")
				f.Query.Plan.Predicates = append([]queryspec.Predicate{p}, base.Plan.Predicates...)
				want = nil
			}
			out, err := resolveGroupFollowUp("tenant", f)
			if !errors.Is(err, want) {
				t.Fatal(out, err, want)
			}
			if want == nil && len(out.Query.Plan.Predicates) != 2 {
				t.Fatal("duplicate key predicate appended")
			}
		})
	}
}

func TestGroupFollowUpHTTP(t *testing.T) {
	for _, scenario := range []string{"selected", "drop", "wrong-type", "array", "bad-key", "unknown-key"} {
		t.Run(scenario, func(t *testing.T) {
			p, id := questionFixture(t)
			q := followUpTestQuery(id)
			q.Plan.GroupBy = []string{id}
			f := &QuestionFollowUp{DataPolicy: "current", Query: q, GroupKeys: []QuestionGroupKey{{Type: "integer", State: "value", Value: json.RawMessage(`9007199254740993`)}}}
			code, calls := 200, 0
			switch scenario {
			case "wrong-type":
				f.GroupKeys[0].Type = "string"
				f.GroupKeys[0].Value = json.RawMessage(`"x"`)
				code = 409
			case "array":
				for i := range p.page.Fields {
					if p.page.Fields[i].ID == id {
						p.page.Fields[i].ArrayAncestors = []string{`$["items"][]`}
					}
				}
				code = 422
			case "bad-key":
				f.GroupKeys[0].Value = json.RawMessage(`true`)
				code = 400
			case "unknown-key":
				code = 400
			}
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				var c QuestionContext
				if json.Unmarshal(b, &c) != nil || c.FollowUp == nil || len(c.FollowUp.Selection.Predicates) != 2 || len(c.FollowUp.Selection.GroupBy) != 0 || strings.Contains(string(b), "group_keys") {
					t.Fatal("unresolved group sent to model", string(b))
				}
				plan := c.FollowUp.Selection
				plan.Mode = "count"
				if scenario == "drop" {
					plan.Predicates = plan.Predicates[:1]
				}
				return queryProposal(plan), nil
			}))
			b, _ := json.Marshal(map[string]any{"question": "How many in that group?", "scope": []QuestionScope{{Collection: "things"}}, "follow_up": f})
			if scenario == "unknown-key" {
				b = []byte(strings.Replace(string(b), `"group_keys":`, `"":{},"group_keys":`, 1))
			}
			w := request(s, "POST", "/v2/questions", string(b), nil)
			if w.Code != code {
				t.Fatal(w.Code, w.Body.String())
			}
			if code != 200 {
				if calls != 0 || p.executions != 0 {
					t.Fatal("invalid group spent inference")
				}
				return
			}
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || calls != 1 {
				t.Fatal(w.Body.String(), calls)
			}
			if scenario == "drop" {
				if out.Status != "abstained" || p.executions != 0 {
					t.Fatal("group selection dropped", w.Body.String())
				}
			} else if out.Status != "answered" || out.FollowUp == nil || len(out.FollowUp.GroupKeys) != 0 || len(out.FollowUp.Query.Plan.Predicates) != 2 {
				t.Fatal(w.Body.String())
			}
		})
	}
}
