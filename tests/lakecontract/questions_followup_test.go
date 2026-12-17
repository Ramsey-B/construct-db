package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeQuestionFollowUp(t *testing.T)              { runLakeQuestionFollowUp(t, false) }
func TestLakeQuestionFollowUpLive(t *testing.T)          { runLakeQuestionFollowUp(t, true) }
func TestLakeQuestionFollowUpFromQuery(t *testing.T)     { runLakeQuestionFollowUp(t, false, true) }
func TestLakeQuestionFollowUpFromQueryLive(t *testing.T) { runLakeQuestionFollowUp(t, true, true) }

// Frozen independent identities/bytes/count/sum, not an oracle made from model
// plans. Duplicate target records and array witnesses intentionally differ.
func runLakeQuestionFollowUp(t *testing.T, live bool, directPrior ...bool) {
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
	scope := []string{"assets", "people", "teams", "departments"}
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		var raw []byte
		var err error
		started := time.Now()
		if live {
			raw, err = provider.ProposeStructured(ctx, instructions, body, schema)
		} else {
			var meta struct {
				Version       string                          `json:"version"`
				Searches      []collectionapi.DiscoverySearch `json:"searches"`
				QueryMetadata *collectionapi.QuestionContext  `json:"query_metadata"`
				Inspections   []struct {
					Collection string                          `json:"collection"`
					Related    []schemacatalog.CollectionEntry `json:"related_collections"`
				} `json:"inspections"`
			}
			if err := json.Unmarshal(body, &meta); err != nil {
				return nil, err
			}
			decision := map[string]any{"status": "query", "plan": plan}
			if meta.Version == "collection-discovery-v1" {
				known, inspected := map[string]bool{}, map[string]bool{}
				for _, search := range meta.Searches {
					for _, c := range search.Page.Collections {
						known[c.Collection] = true
					}
				}
				for _, i := range meta.Inspections {
					inspected[i.Collection] = true
					for _, c := range i.Related {
						known[c.Collection] = true
					}
				}
				complete := true
				for _, c := range scope {
					complete = complete && known[c]
				}
				switch {
				case len(meta.Searches) == 0:
					decision = map[string]any{"action": "resolve", "collection": "assets"}
				case complete && meta.QueryMetadata != nil:
					decision = map[string]any{"action": "query", "collections": scope, "plan": plan}
				case complete:
					decision = map[string]any{"action": "select", "collections": scope}
				default:
					for _, c := range scope {
						if known[c] && !inspected[c] {
							decision = map[string]any{"action": "inspect", "collection": c}
							break
						}
					}
				}
			}
			raw, err = json.Marshal(map[string]any{"version": meta.Version, "decision": decision})
		}
		var decision struct {
			Decision struct{ Action, Status string }
		}
		_ = json.Unmarshal(raw, &decision)
		t.Logf("followup_model live=%t call=%d action=%s status=%s failed=%t elapsed_ms=%d", live, calls, decision.Decision.Action, decision.Decision.Status, err != nil, time.Since(started).Milliseconds())
		if err == nil && duringPlanning != nil && (decision.Decision.Action == "query" || decision.Decision.Status == "query") {
			mutate := duringPlanning
			duringPlanning = nil
			mutate()
		}
		return raw, err
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	base := f.query("assets", scope, []string{"owners", "teams", "departments"})
	base.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	base.Plan.Mode = "count"
	plan = base.Plan
	ask := func(name, question string, prior *collectionapi.QuestionFollowUp, count int64, sum string, ids ...string) collectionapi.QuestionResult {
		t.Helper()
		calls = 0
		started := time.Now()
		body := h.metadata("primary", "POST", "questions", map[string]any{"question": question, "follow_up": prior}, 200)
		var out collectionapi.QuestionResult
		if json.Unmarshal(body, &out) != nil || out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != count || out.FollowUp == nil || out.Discovery == nil {
			t.Fatalf("%s wrong answer: %s", name, body)
		}
		if sum != "" && (out.Result.Sum == nil || *out.Result.Sum != sum) {
			t.Fatalf("%s wrong exact sum: %s", name, body)
		}
		if ids != nil {
			got := []string{}
			for _, r := range out.Result.Records {
				got = append(got, r.ID)
				if r.ID == "a1" && r.Raw != treeAssetRaw {
					t.Fatal("raw asset bytes changed")
				}
				if r.ID == "p1" || r.ID == "p2" {
					if r.Raw != `{"id":"u1","team":"t1"}` {
						t.Fatal("raw person bytes changed")
					}
				}
			}
			if !reflect.DeepEqual(got, ids) {
				t.Fatalf("%s identities=%v want=%v", name, got, ids)
			}
		}
		assertQuestionReplay(t, h, out)
		t.Logf("followup case=%s live=%t exact=true count=%d calls=%d elapsed_ms=%d", name, live, count, calls, time.Since(started).Milliseconds())
		return out
	}
	var initial collectionapi.QuestionResult
	if len(directPrior) != 0 && directPrior[0] {
		// Isolate the documented query-context API from standalone NL bootstrap
		// availability. This precondition is exact execution, NOT model evidence.
		treeAnswer(t, h, base, 2, "")
		initial.FollowUp = &collectionapi.QuestionFollowUp{DataPolicy: "current", Query: base}
		t.Log("followup precondition=direct_verified_query initial_NL_graded=false")
	} else {
		initial = ask("initial", "How many distinct assets have a member linked to a person in an enabled team and that same member linked to an enabled department?", nil, 2, "")
	}
	plan = base.Plan
	plan.Mode = "sum"
	plan.SumField = f.fields["assets"][`$["cost"]`]
	ask("exact-sum", "What is the exact sum of cost for those assets, counting each asset once?", initial.FollowUp, 2, "9007199254741000")
	plan = base.Plan
	plan.Mode = "records"
	plan.Collection, plan.Output = "people", "people"
	ask("related-people", "Return the original people records connected to those assets through their matching members.", initial.FollowUp, 2, "", "p1", "p2")
	plan = base.Plan
	plan.Mode = "records"
	plan.Predicates = append(append([]queryspec.Predicate(nil), base.Plan.Predicates...), f.pred("assets", `$["members"][]["active"]`, "eq", "true"))
	narrowed := ask("narrow-array", "Return those assets whose matching member has active equal to true.", initial.FollowUp, 1, "", "a1")
	plan.Mode = "count"
	duringPlanning = func() {
		m := h.write("primary", "assets", "a3", `{"region":"west","cost":7,"members":[{"id":"u1","dept":"d1","active":true}]}`, false)
		h.ready("primary", "assets", []collectionapi.After{{RecordID: "a3", OperationID: m.op}})
	}
	ask("current-during-write", "How many of those assets are there now?", narrowed.FollowUp, 2, "")
	if duringPlanning != nil {
		t.Fatal("write did not occur during planning")
	}
	if live {
		return
	}
	// Page size changes transport, never the inherited population.
	plan = base.Plan
	plan.Mode = "records"
	body := h.metadata("primary", "POST", "questions", map[string]any{"question": "Return those assets.", "follow_up": initial.FollowUp, "limits": map[string]int{"rows": 1}}, 200)
	var paged collectionapi.QuestionResult
	if json.Unmarshal(body, &paged) != nil || paged.Page == nil || !paged.Page.HasMore || paged.FollowUp == nil {
		t.Fatal("page context missing", string(body))
	}
	plan = base.Plan
	ask("whole-selection-not-page", "How many of those assets?", paged.FollowUp, 2, "")
	// Losing any inherited condition fails closed, even if this fixture's answer
	// would happen to be unchanged. No successful query/reusable context escapes.
	plan.Predicates = nil
	body = h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": initial.FollowUp}, 200)
	var refused collectionapi.QuestionResult
	if json.Unmarshal(body, &refused) != nil || refused.Status != "abstained" || refused.Reason != "invalid_proposal" || refused.FollowUp != nil || len(refused.ExecutedQueries) != 0 {
		t.Fatal("lost prior selection", string(body))
	}
	before := calls
	h.metadata("other", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": initial.FollowUp}, 404)
	old := *initial.FollowUp
	old.DataPolicy = "previous_snapshot"
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": old}, 422)
	h.metadata("primary", "POST", "relationships/owners/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	h.metadata("primary", "POST", "questions", map[string]any{"question": "How many of those assets?", "follow_up": initial.FollowUp}, 409)
	if calls != before {
		t.Fatal("invalid context consumed inference")
	}
}
