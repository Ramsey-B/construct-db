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
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeQuestionSnapshot(t *testing.T)     { runQuestionSnapshot(t, false) }
func TestLakeQuestionSnapshotLive(t *testing.T) { runQuestionSnapshot(t, true) }

func runQuestionSnapshot(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("isolated opt-in fixture")
	}
	var provider collectionapi.ModelProvider
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		provider = p
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var plan queryspec.Plan
	var duringPlanning func()
	calls := 0
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		var out []byte
		var err error
		if live {
			out, err = provider.ProposeStructured(ctx, instructions, body, schema)
		} else {
			out, err = json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
		}
		if duringPlanning != nil {
			f := duringPlanning
			duringPlanning = nil
			f()
		}
		return out, err
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	q := f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"})
	q.Plan.Mode = "count"
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	var original collectionapi.Result
	if live {
		b := h.expect("primary", "assets", "POST", "/queries/snapshots/start", q, "", 200)
		if json.Unmarshal(b, &original) != nil {
			t.Fatal(string(b))
		}
		t.Log("snapshot precondition=direct_verified_query initial_NL_graded=false")
	} else {
		plan = q.Plan
		in := collectionapi.QuestionRequest{Question: "How many matching assets?", RetainSnapshot: true, Limits: q.Limits}
		for _, col := range q.Collections {
			in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col.Collection})
		}
		b := h.metadata("primary", "POST", "questions", in, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Status != "answered" || out.Result == nil || out.FollowUp == nil || out.FollowUp.DataPolicy != "previous_snapshot" {
			t.Fatal("initial NL retention", string(b))
		}
		original = *out.Result
		q = out.ExecutedQueries[0]
	}
	if !original.Complete || original.Count != 2 || original.Snapshot == nil {
		t.Fatal("initial exact answer or reference missing", original)
	}
	ref := *original.Snapshot
	prior := &collectionapi.QuestionFollowUp{DataPolicy: "previous_snapshot", Query: q, Snapshot: &ref}
	// Cost changes TYPE, one selected asset disappears, one related person is
	// deleted. Today's schema and data must never substitute for the old cut.
	m := h.write("primary", "assets", "a1", `{"region":"west","cost":"changed-type","members":[{"id":"u1","dept":"d1","active":false}]}`, false)
	d := h.write("primary", "assets", "a3", "", true)
	h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}, {RecordID: "a3", OperationID: d.op}})
	d = h.write("primary", "people", "p2", "", true)
	h.ready("primary", "people", []collectionapi.After{{RecordID: "p2", OperationID: d.op}})
	h.close()
	h.open() // no reader or process-local schema state survives
	ask := func(name, question string, context *collectionapi.QuestionFollowUp, count int64, sum string, ids ...string) collectionapi.QuestionResult {
		t.Helper()
		calls = 0
		start := time.Now()
		b := h.metadata("primary", "POST", "questions", map[string]any{"question": question, "follow_up": context}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != count || len(out.ExecutedQueries) != 1 {
			t.Fatal(name, string(b))
		}
		if sum != "" && (out.Result.Sum == nil || *out.Result.Sum != sum) {
			t.Fatal("historical sum", string(b))
		}
		if ids != nil {
			got := []string{}
			for _, r := range out.Result.Records {
				got = append(got, r.ID)
				if r.ID == "a1" && r.Raw != treeAssetRaw {
					t.Fatal("current/raw bytes substituted")
				}
			}
			if !reflect.DeepEqual(got, ids) {
				t.Fatal("identity oracle", got, ids)
			}
		}
		if context.DataPolicy == "previous_snapshot" {
			if out.FollowUp == nil || out.FollowUp.Snapshot == nil || *out.FollowUp.Snapshot != ref || !reflect.DeepEqual(out.Result.Collections, original.Collections) {
				t.Fatal("changed source vector or sliding retention", string(b))
			}
			replay := h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": out.ExecutedQueries[0]}, "", 200)
			var r collectionapi.Result
			if json.Unmarshal(replay, &r) != nil {
				t.Fatal(string(replay))
			}
			r.ExecutedQueries = nil
			if !reflect.DeepEqual(r, *out.Result) {
				t.Fatal("snapshot replay differs", string(replay), string(b))
			}
		} else {
			assertQuestionReplay(t, h, out)
		}
		t.Logf("snapshot case=%s live=%t exact=true calls=%d elapsed_ms=%d", name, live, calls, time.Since(start).Milliseconds())
		return out
	}
	plan = q.Plan
	plan.Mode = "sum"
	plan.SumField = f.fields["assets"][`$["cost"]`]
	ask("old-exact-sum", "What is the exact sum of cost for those assets, counting each asset once?", prior, 2, "9007199254741000")
	plan = q.Plan
	plan.Mode = "records"
	plan.Collection, plan.Output = "people", "people"
	ask("old-related-people", "Return the original people records connected to those assets through their matching members.", prior, 2, "", "p1", "p2")
	plan = q.Plan
	plan.Mode = "records"
	plan.Predicates = append(append([]queryspec.Predicate(nil), q.Plan.Predicates...), f.pred("assets", `$["members"][]["active"]`, "eq", "true"))
	ask("old-array-filter", "Return those assets whose matching member has active equal to true.", prior, 1, "", "a1")
	plan = q.Plan
	ask("old-count", "How many of those assets?", prior, 2, "")
	current := *prior
	current.DataPolicy = "current"
	current.Snapshot = nil
	// Explicit scope isolates freshness-policy semantics from initial discovery
	// availability; pinned requests themselves already have resolved scope.
	calls = 0
	in := collectionapi.QuestionRequest{Question: "How many of those assets?", FollowUp: &current, Limits: q.Limits}
	for _, col := range q.Collections {
		in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col.Collection})
	}
	b := h.metadata("primary", "POST", "questions", in, 200)
	var now collectionapi.QuestionResult
	if json.Unmarshal(b, &now) != nil || now.Result == nil || now.Result.Count != 1 || !now.Result.Complete {
		t.Fatal("current policy did not advance", string(b))
	}
	assertQuestionReplay(t, h, now)
	t.Logf("snapshot case=current-count live=%t exact=true calls=%d", live, calls)
	if live {
		h.expect("primary", ref.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
		return
	}
	before := calls
	bad := *prior
	bad.Query.Plan.Predicates = nil
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those?", "follow_up": bad}, 400)
	h.metadata("other", "POST", "questions", map[string]any{"question": "How many of those?", "follow_up": prior}, 410)
	h.expect("primary", "people", "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": q}, "", 410)
	tampered := ref.Token[:len(ref.Token)-2] + "XX"
	h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": tampered, "query": q}, "", 400)
	h.expect("primary", ref.Collection, "POST", "/queries/pages/continue", map[string]string{"cursor": strings.TrimPrefix(ref.Token, "qs1.")}, "", 400)
	if calls != before {
		t.Fatal("invalid context consumed inference")
	}
	// Closing during inference rejects the answer and never recaptures latest.
	duringPlanning = func() {
		h.expect("primary", ref.Collection, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
	}
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those?", "follow_up": prior}, 410)
	before = calls
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those?", "follow_up": prior}, 410)
	if calls != before {
		t.Fatal("expired snapshot consumed inference")
	}
	// Fresh current snapshot, then revoke a retained mapping. Reads refuse but
	// authorized close must still release retention after revocation.
	b = h.expect("primary", "assets", "POST", "/queries/snapshots/start", now.ExecutedQueries[0], "", 200)
	var fresh collectionapi.Result
	json.Unmarshal(b, &fresh)
	h.metadata("primary", "POST", "relationships/owners/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	h.expect("primary", "assets", "POST", "/queries/snapshots/execute", map[string]any{"token": fresh.Snapshot.Token, "query": now.ExecutedQueries[0]}, "", 409)
	h.expect("primary", "assets", "POST", "/queries/snapshots/close", map[string]string{"token": fresh.Snapshot.Token}, "", 204)
}
