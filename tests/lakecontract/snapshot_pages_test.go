package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeSnapshotPages(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var plan queryspec.Plan
	calls := 0
	planner := lakeProposalFunc(func(_ context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
		calls++
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	q := f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"})
	q.Plan.Mode = "count"
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	start := func() collectionapi.QuerySnapshot {
		b := h.expect("primary", "assets", "POST", "/queries/snapshots/start", q, "", 200)
		var r collectionapi.Result
		if json.Unmarshal(b, &r) != nil || r.Count != 2 || r.Snapshot == nil {
			t.Fatal(string(b))
		}
		return *r.Snapshot
	}
	ref, revocable, expiring := start(), start(), start()
	m := h.write("primary", "assets", "a1", `{"region":"west","cost":"changed","members":[]}`, false)
	d := h.write("primary", "assets", "a3", "", true)
	h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}, {RecordID: "a3", OperationID: d.op}})
	d = h.write("primary", "people", "p2", "", true)
	h.ready("primary", "people", []collectionapi.After{{RecordID: "p2", OperationID: d.op}})
	h.close()
	h.open()
	plan = q.Plan
	plan.Mode = "records"
	follow := &collectionapi.QuestionFollowUp{DataPolicy: "previous_snapshot", Query: q, Snapshot: &ref}
	b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: "Return those original assets", FollowUp: follow, Limits: queryspec.Limits{Rows: 1, Bytes: 8192}}, 200)
	var answer collectionapi.QuestionResult
	if json.Unmarshal(b, &answer) != nil || answer.Status != "answered" || answer.Page == nil || answer.FollowUp == nil || answer.FollowUp.DataPolicy != "previous_snapshot" || !reflect.DeepEqual(answer.FollowUp.Snapshot, &ref) || calls != 1 {
		t.Fatal("historical overflow", string(b), calls)
	}
	first := *answer.Page
	check := func(p collectionapi.RecordPage, ref collectionapi.QuerySnapshot, id string, more bool) {
		t.Helper()
		if !p.PageComplete || p.Returned != 1 || len(p.Records) != 1 || p.Records[0].ID != id || p.HasMore != more || p.CursorCollection != "assets" || !p.ExpiresAt.Equal(ref.ExpiresAt) || !reflect.DeepEqual(p.Snapshot, &ref) || len(p.ExecutedQueries) != 1 {
			t.Fatal("page contract", p)
		}
	}
	check(first, ref, "a1", true)
	if first.Records[0].Raw != treeAssetRaw {
		t.Fatal("original bytes changed")
	}
	pageQuery := answer.ExecutedQueries[0]
	next := func(p collectionapi.RecordPage, status int) collectionapi.RecordPage {
		t.Helper()
		b := h.expect("primary", p.CursorCollection, "POST", "/queries/pages/continue", map[string]string{"cursor": p.NextCursor}, "", status)
		var out collectionapi.RecordPage
		if status == 200 && json.Unmarshal(b, &out) != nil {
			t.Fatal(string(b))
		}
		return out
	}
	h.close()
	h.open()
	last := next(first, 200)
	check(last, ref, "a3", false)
	if last.Records[0].Raw != `{"region":"west","cost":7,"members":[{"id":"u1","dept":"d1","active":false}]}` || !reflect.DeepEqual(last.ExecutedQueries, first.ExecutedQueries) || !reflect.DeepEqual(next(first, 200), last) || calls != 1 {
		t.Fatal("restart/replay changed selection or spent inference")
	}
	startPage := func(ref collectionapi.QuerySnapshot, query collectionapi.Query, status int) collectionapi.RecordPage {
		t.Helper()
		b := h.expect("primary", "assets", "POST", "/queries/snapshots/page", map[string]any{"token": ref.Token, "query": query}, "", status)
		var out collectionapi.RecordPage
		if status == 200 && json.Unmarshal(b, &out) != nil {
			t.Fatal(string(b))
		}
		return out
	}
	related := pageQuery
	related.Plan.Collection, related.Plan.Output = "people", "people"
	people := startPage(ref, related, 200)
	check(people, ref, "p1", true)
	check(next(people, 200), ref, "p2", false)
	// A second follow-up keeps the entire selection, not just the first page.
	plan = pageQuery.Plan
	plan.Mode = "count"
	b = h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": answer.FollowUp}, 200)
	var counted collectionapi.QuestionResult
	if json.Unmarshal(b, &counted) != nil || counted.Result == nil || counted.Result.Count != 2 || calls != 2 {
		t.Fatal("page became antecedent", string(b))
	}
	narrow := pageQuery
	narrow.Plan.Predicates = append(append([]queryspec.Predicate{}, pageQuery.Plan.Predicates...), f.pred("assets", `$["cost"]`, "gt", "7"))
	check(startPage(ref, narrow, 200), ref, "a1", false)
	bad := pageQuery
	bad.Plan.Predicates = nil
	startPage(ref, bad, 400)
	bad = pageQuery
	bad.Plan.Mode = "count"
	startPage(ref, bad, 400)
	for _, tc := range []struct {
		tenant, col, token string
		code               int
	}{{"other", "assets", ref.Token, 410}, {"primary", "people", ref.Token, 410}, {"primary", "assets", ref.Token + "x", 400}} {
		h.expect(tc.tenant, tc.col, "POST", "/queries/snapshots/page", map[string]any{"token": tc.token, "query": pageQuery}, "", tc.code)
	}
	// Closing one child cannot release the shared parent pin or another child.
	h.expect("primary", "assets", "POST", "/queries/pages/close", map[string]string{"cursor": first.NextCursor}, "", 204)
	next(first, 410)
	// Restart-triggered cleanup must reclaim only the closed child's state,
	// leaving the shared parent pin available to its sibling and future queries.
	h.close()
	h.open()
	childID := strings.Split(first.NextCursor, ".")[0]
	deadline := time.Now().Add(3 * time.Second)
	for {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM lake_admission.record_cursors WHERE namespace=$1 AND id=$2`, warehouse, childID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("closed child was not automatically reclaimed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	check(next(people, 200), ref, "p2", false)
	h.expect("primary", "assets", "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": q}, "", 200)
	h.expect("primary", "assets", "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
	next(people, 410)
	startPage(ref, pageQuery, 410)
	// Store-clock parent expiry invalidates a still-live signed child.
	ep := startPage(expiring, pageQuery, 200)
	parentID := strings.Split(strings.TrimPrefix(expiring.Token, "qs1."), ".")[0]
	if _, err := db.Exec(`UPDATE lake_admission.record_cursors SET until_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND id=$2`, warehouse, parentID); err != nil {
		t.Fatal(err)
	}
	next(ep, 410)
	rp := startPage(revocable, pageQuery, 200)
	h.metadata("primary", "POST", "relationships/owners/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	next(rp, 409)
	startPage(revocable, pageQuery, 409)
	h.expect("primary", "assets", "POST", "/queries/pages/close", map[string]string{"cursor": rp.NextCursor}, "", 204)
	h.expect("primary", "assets", "POST", "/queries/snapshots/close", map[string]string{"token": revocable.Token}, "", 204)
	t.Logf("snapshot pages: exact assets/related people; cold restart/replay; narrowed filters; inherited full selection; one call per NL answer; fixed expiry; child-close/cleanup isolation; parent-close/expiry/revocation guards pass; warehouse=%s", warehouse)
}
