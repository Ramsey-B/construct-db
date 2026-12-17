package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
)

func TestLakeQuestionGroupFollowUp(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, projected := range []bool{false, true} {
		name := "raw"
		if projected {
			name = "projected"
		}
		t.Run(name, func(t *testing.T) { runGroupFollowUp(t, projected) })
	}
}

func runGroupFollowUp(t *testing.T, projected bool) {
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	var initial queryspec.Plan
	mode, sumField, root, drop := "count", "", "", false
	calls := 0
	planner := lakeProposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
		calls++
		var meta collectionapi.QuestionContext
		if json.Unmarshal(b, &meta) != nil {
			t.Fatal(string(b))
		}
		p := initial
		if meta.FollowUp != nil {
			p = meta.FollowUp.Selection
			if len(p.GroupBy) != 0 {
				t.Fatal("group not resolved before inference")
			}
			p.Mode, p.SumField = mode, sumField
			if root != "" {
				p.Collection, p.Output = root, root
			}
			if drop {
				p.Predicates = p.Predicates[:len(p.Predicates)-1]
			}
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": p}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	docs := map[string]string{
		"a": ` {"cohort":"alpha","enabled":true,"serial":9007199254740993,"bucket":null,"amount":5} `,
		"b": `{"cohort":"alpha","enabled":true,"serial":9007199254740993,"bucket":null,"amount":7}`,
		"c": `{"cohort":"alpha","enabled":true,"serial":9007199254740992,"bucket":null,"amount":100}`,
		"d": `{"cohort":"alpha","enabled":true,"serial":9007199254740993,"amount":11}`,
		"e": `{"cohort":"alpha","enabled":true,"serial":9007199254740993,"bucket":"","amount":13}`,
		"f": `{"cohort":"alpha","enabled":false,"serial":9007199254740993,"bucket":null,"amount":17}`,
		"g": `{"cohort":"beta","enabled":true,"serial":9007199254740993,"bucket":null,"amount":19}`,
	}
	f.seed("entries", docs)
	q := f.query("entries", []string{"entries"}, nil)
	q.Plan.Mode = "count"
	for _, path := range []string{`$["cohort"]`, `$["enabled"]`, `$["serial"]`, `$["bucket"]`} {
		q.Plan.GroupBy = append(q.Plan.GroupBy, f.fields["entries"][path])
	}
	q.Plan.Predicates = []queryspec.Predicate{f.pred("entries", `$["amount"]`, "gt", "0")}
	q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred("entries", `$["cohort"]`, "eq", `"alpha"`)}}, {Predicates: []queryspec.Predicate{f.pred("entries", `$["cohort"]`, "eq", `"beta"`)}}}
	initial = q.Plan
	b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: "Count entries by cohort, enabled, serial and bucket.", Scope: []collectionapi.QuestionScope{{Collection: "entries"}}, Limits: q.Limits, RetainSnapshot: true}, 200)
	var grouped collectionapi.QuestionResult
	if json.Unmarshal(b, &grouped) != nil || grouped.Result == nil || grouped.Result.Count != 7 || grouped.FollowUp == nil || grouped.FollowUp.Snapshot == nil || len(grouped.FollowUp.Query.Plan.GroupBy) != 4 || calls != 1 {
		t.Fatal("grouped context missing", string(b))
	}
	var groups []struct {
		Keys  []collectionapi.QuestionGroupKey `json:"keys"`
		Count int64                            `json:"count"`
	}
	if json.Unmarshal(grouped.Result.Groups, &groups) != nil || len(groups) != 6 {
		t.Fatal("groups", string(grouped.Result.Groups))
	}
	var keys []collectionapi.QuestionGroupKey
	for _, g := range groups {
		if g.Count == 2 {
			keys = g.Keys
		}
	}
	if len(keys) != 4 || string(keys[2].Value) != "9007199254740993" || keys[3].State != "null" {
		t.Fatal("lossy group keys", keys)
	}
	// No group is guessed, and clarification costs no inference.
	b = h.metadata("primary", "POST", "questions", map[string]any{"question": "Return those.", "follow_up": grouped.FollowUp}, 200)
	var ambiguous collectionapi.QuestionResult
	if json.Unmarshal(b, &ambiguous) != nil || ambiguous.Status != "abstained" || ambiguous.Reason != "ambiguous_request" || calls != 1 {
		t.Fatal(string(b), calls)
	}
	selected := *grouped.FollowUp
	selected.GroupKeys = keys
	ask := func(follow collectionapi.QuestionFollowUp, limits queryspec.Limits) collectionapi.QuestionResult {
		t.Helper()
		before := calls
		// This finite contract test scripts final plans, not scope-discovery
		// decisions. Fix the already-known collection set for both policies.
		scope := []collectionapi.QuestionScope{}
		for _, col := range follow.Query.Collections {
			scope = append(scope, collectionapi.QuestionScope{Collection: col.Collection})
		}
		b := h.metadata("primary", "POST", "questions", map[string]any{"question": "Query the selected group.", "follow_up": follow, "scope": scope, "limits": limits}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || calls != before+1 {
			t.Fatal(string(b), calls, before)
		}
		return out
	}
	// Missing and empty string are separate groups from explicit JSON null.
	for _, tc := range []struct{ state, value, id string }{{"missing", "null", "d"}, {"value", `""`, "e"}} {
		f := selected
		f.GroupKeys = append([]collectionapi.QuestionGroupKey{}, keys...)
		f.GroupKeys[3].State, f.GroupKeys[3].Value = tc.state, json.RawMessage(tc.value)
		mode = "records"
		out := ask(f, q.Limits)
		if out.Result == nil || len(out.Result.Records) != 1 || out.Result.Records[0].ID != tc.id {
			t.Fatal("group state conflated", out)
		}
	}
	// Mutate membership, then restart before historical/current contrast.
	var receipts []collectionapi.After
	for _, m := range []acceptanceMutation{h.write("primary", "entries", "a", `{"cohort":"beta","enabled":true,"serial":9007199254740993,"bucket":null,"amount":1000}`, false), h.write("primary", "entries", "b", "", true), h.write("primary", "entries", "h", `{"cohort":"alpha","enabled":true,"serial":9007199254740993,"bucket":null,"amount":23}`, false)} {
		receipts = append(receipts, collectionapi.After{RecordID: m.id, OperationID: m.op})
	}
	h.ready("primary", "entries", receipts)
	h.close()
	h.open()
	mode = "records"
	out := ask(selected, queryspec.Limits{Rows: 1, Bytes: 8192})
	if out.Page == nil || !out.Page.HasMore || !reflect.DeepEqual(out.Page.Records, []collectionapi.QueryRecord{{ID: "a", Raw: docs["a"]}}) || out.FollowUp == nil || len(out.FollowUp.GroupKeys) != 0 || len(out.FollowUp.Query.Plan.GroupBy) != 0 || len(out.FollowUp.Query.Plan.Predicates) != 5 {
		t.Fatal("selected old page", out)
	}
	b = h.expect("primary", "entries", "POST", "/queries/pages/continue", map[string]string{"cursor": out.Page.NextCursor}, "", 200)
	var last collectionapi.RecordPage
	if json.Unmarshal(b, &last) != nil || last.HasMore || !reflect.DeepEqual(last.Records, []collectionapi.QueryRecord{{ID: "b", Raw: docs["b"]}}) {
		t.Fatal("selected old tail", string(b))
	}
	mode = "count"
	count := ask(*out.FollowUp, q.Limits)
	if count.Result == nil || count.Result.Count != 2 {
		t.Fatal("page instead of group count", count)
	}
	mode, sumField = "sum", f.fields["entries"][`$["amount"]`]
	total := ask(selected, q.Limits)
	if total.Result == nil || total.Result.Sum == nil || *total.Result.Sum != "12" {
		t.Fatal("historical group sum", total)
	}
	mode, sumField = "count", ""
	current := selected
	current.DataPolicy, current.Snapshot = "current", nil
	now := ask(current, q.Limits)
	if now.Result == nil || now.Result.Count != 1 {
		t.Fatal("current group did not reevaluate", now)
	}
	// Grouped overflow is still a whole-result refusal, never a limited total.
	q.Collections[0].Generation = h.ready("primary", "entries", nil).Generation
	q.Limits.Rows = 1
	h.expect("primary", "entries", "POST", "/queries/snapshots/start", q, "", 422)
	// Approved multi-hop joins and same-member array selection survive drill-down.
	tree := seedJoinTree(h)
	joined := tree.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"})
	joined.Plan.Mode, joined.Plan.GroupBy = "count", []string{tree.fields["assets"][`$["region"]`]}
	joined.Plan.Predicates = []queryspec.Predicate{tree.pred("teams", `$["enabled"]`, "eq", "true"), tree.pred("departments", `$["enabled"]`, "eq", "true")}
	initial = joined.Plan
	in := collectionapi.QuestionRequest{Question: "Count matching assets by region.", Limits: joined.Limits, RetainSnapshot: true}
	for _, col := range joined.Collections {
		in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col.Collection})
	}
	b = h.metadata("primary", "POST", "questions", in, 200)
	var byRegion collectionapi.QuestionResult
	if json.Unmarshal(b, &byRegion) != nil || byRegion.Result == nil || byRegion.Result.Count != 2 || byRegion.FollowUp == nil {
		t.Fatal(string(b))
	}
	follow := *byRegion.FollowUp
	follow.GroupKeys = []collectionapi.QuestionGroupKey{{Type: "string", State: "value", Value: json.RawMessage(`"west"`)}}
	mode, root = "records", "people"
	people := ask(follow, joined.Limits)
	if people.Result == nil || len(people.Result.Records) != 2 || people.Result.Records[0].ID != "p1" || people.Result.Records[1].ID != "p2" {
		t.Fatal("related group output", people)
	}
	drop = true
	refused := ask(follow, joined.Limits)
	if refused.Status != "abstained" || refused.Reason != "invalid_proposal" || refused.Result != nil || refused.Page != nil {
		t.Fatal("group predicate dropped", refused)
	}
	t.Logf("projected=%t: explicit 4-key groups, exact >2^53 values, null/missing/empty distinction, historical pages/count/sum through mutations/restart, current contrast, multi-join related output and lost-group refusal pass; scripted calls=%d", projected, calls)
}
