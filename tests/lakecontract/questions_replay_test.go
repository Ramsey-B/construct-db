package lakecontract

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func assertQuestionReplay(t *testing.T, h *acceptanceHTTP, out collectionapi.QuestionResult) collectionapi.Query {
	t.Helper()
	if out.Status != "answered" || out.Result == nil || len(out.ExecutedQueries) != 1 {
		t.Fatal("missing successful executed query", out)
	}
	q := out.ExecutedQueries[0]
	if !reflect.DeepEqual(q.Plan, *out.Plan) {
		t.Fatal("legacy plan and executed plan disagree")
	}
	b := h.expect("primary", q.Plan.Collection, "POST", "/queries/execute", q, "", 200)
	var replay collectionapi.Result
	if json.Unmarshal(b, &replay) != nil || !reflect.DeepEqual(replay.ExecutedQueries, out.ExecutedQueries) {
		t.Fatal("direct response must expose the executed request", string(b))
	}
	replay.ExecutedQueries = nil
	if !reflect.DeepEqual(replay, *out.Result) {
		t.Fatal("replayed query changed exact data or source identities", string(b))
	}
	return q
}

// This tests response/replay semantics, not model interpretation: the provider is
// scripted, while inference, authority checks, HTTP and bucket execution are real.
func TestLakeQuestionReplay(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var plan queryspec.Plan
	calls := 0
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a,
		planner: lakeProposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
			calls++
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
		})}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	plan = f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"}).Plan
	plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	request := collectionapi.QuestionRequest{Question: "Return assets whose same member connects to an enabled team and department.", Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	for _, col := range []string{"assets", "people", "teams", "departments"} {
		request.Scope = append(request.Scope, collectionapi.QuestionScope{Collection: col})
	}
	b := h.metadata("primary", "POST", "questions", request, 200)
	var out collectionapi.QuestionResult
	if json.Unmarshal(b, &out) != nil || out.Result == nil || out.Result.Count != 2 {
		t.Fatal(string(b))
	}
	q := assertQuestionReplay(t, h, out)
	if len(q.Collections) != 4 || len(q.Relationships) != 3 {
		t.Fatal("incomplete replay vectors", q)
	}
	for _, col := range q.Collections {
		if col.Source != "" {
			t.Fatal("response-only source identity must not enter replay request")
		}
	}
	// Users can refine predicates without another model call. Same-element
	// semantics and exact raw bytes still come from the ordinary validator.
	q.Plan.Predicates = append(q.Plan.Predicates, f.pred("assets", `$["members"][]["active"]`, "eq", "true"))
	edited := treeAnswer(t, h, q, 1, "", "a1")
	if edited.Records[0].Raw != treeAssetRaw || calls != 1 {
		t.Fatal("edited replay changed raw bytes or called model")
	}
	reject := func(token string, status int) {
		t.Helper()
		b := h.metadata(token, "POST", "collections/"+url.PathEscape(q.Plan.Collection)+"/queries/execute", q, status)
		if strings.Contains(string(b), `"executed_queries"`) || strings.Contains(string(b), `"records"`) {
			t.Fatal("failed replay published data or queries", string(b))
		}
	}
	reject("other", 404)
	h.metadata("primary", "POST", "relationships/owners/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	reject("primary", 409)
	// A single-collection answer also carries receipt bindings. A later write
	// makes the old generation unusable; replay isn't time-travel or authority.
	m := h.write("primary", "standalone", "x", ` {"n":1} `, false)
	g := h.ready("primary", "standalone", []collectionapi.After{{RecordID: "x", OperationID: m.op}})
	plan = queryspec.Plan{Collection: "standalone", Output: "left", Mode: "count"}
	request.Scope = []collectionapi.QuestionScope{{Collection: "standalone", After: []collectionapi.After{{RecordID: "x", OperationID: m.op}}}}
	b = h.metadata("primary", "POST", "questions", request, 200)
	out = collectionapi.QuestionResult{}
	if json.Unmarshal(b, &out) != nil {
		t.Fatal(string(b))
	}
	q = assertQuestionReplay(t, h, out)
	if q.Generation != g.Generation || !reflect.DeepEqual(q.After, request.Scope[0].After) {
		t.Fatal("receipt/generation binding lost", q)
	}
	m = h.write("primary", "standalone", "x", `{"n":2}`, false)
	h.ready("primary", "standalone", []collectionapi.After{{RecordID: "x", OperationID: m.op}})
	reject("primary", 409)
}
