package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

func TestLakeQuestionPolicy(t *testing.T)     { runLakeQuestionPolicy(t, false) }
func TestLakeQuestionPolicyLive(t *testing.T) { runLakeQuestionPolicy(t, true) }

// Exact original-byte/count/integer-sum oracles. No domain mapping in production:
// eight generic collections, seven explicitly approved edges, duplicate targets
// and a nonmatching full chain. A caller sends only natural-language text.
func runLakeQuestionPolicy(t *testing.T, live bool) {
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
	var scope []string
	calls := 0
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		if live {
			started := time.Now()
			raw, err := provider.ProposeStructured(ctx, instructions, body, schema)
			var decision struct {
				Decision struct{ Action, Status string }
			}
			_ = json.Unmarshal(raw, &decision)
			t.Logf("policy_model call=%d action=%s status=%s failed=%t elapsed_ms=%d", calls, decision.Decision.Action, decision.Decision.Status, err != nil, time.Since(started).Milliseconds())
			return raw, err
		}
		var meta struct {
			Version       string                          `json:"version"`
			Searches      []collectionapi.DiscoverySearch `json:"searches"`
			QueryMetadata *collectionapi.QuestionContext  `json:"query_metadata"`
			Inspections   []struct {
				Collection string `json:"collection"`
				Related    []struct {
					Collection string `json:"collection"`
				} `json:"related_collections"`
			} `json:"inspections"`
		}
		if err := json.Unmarshal(body, &meta); err != nil {
			return nil, err
		}
		decision := map[string]any{"status": "query", "plan": plan}
		if meta.Version == "collection-discovery-v1" {
			known, inspected := map[string]bool{}, map[string]bool{}
			for _, s := range meta.Searches {
				for _, c := range s.Page.Collections {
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
				decision = map[string]any{"action": "resolve", "collection": "stage0"}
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
		return json.Marshal(map[string]any{"version": meta.Version, "decision": decision})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	originals := map[string]string{"p1": ` {"id":"ok","next":"ok","cost":9007199254740993} `, "p2": `{"id":"ok","next":"ok","cost":7}`, "p3": `{"id":"bad","next":"bad","cost":11}`}
	f.seed("stage0", originals)
	for i := 1; i < 8; i++ {
		docs := map[string]string{"ok": `{"id":"ok","next":"ok","enabled":true}`, "bad": `{"id":"bad","next":"bad","enabled":false}`}
		if i == 2 {
			docs["duplicate"] = docs["ok"]
		}
		col, prior := fmt.Sprintf("stage%d", i), fmt.Sprintf("stage%d", i-1)
		f.seed(col, docs)
		f.relation(fmt.Sprintf("edge%d", i), prior, col, `$["next"]`, `$["id"]`, "")
	}
	for _, n := range []int{5, 8} {
		for _, mode := range []string{"count", "sum", "records"} {
			t.Run(fmt.Sprintf("%d-%s", n, mode), func(t *testing.T) {
				previous := h.t
				h.t = t
				defer func() { h.t = previous }()
				scope = nil
				for i := 0; i < n; i++ {
					scope = append(scope, fmt.Sprintf("stage%d", i))
				}
				last := scope[len(scope)-1]
				plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "stage0", Output: "stage0", Mode: mode, Predicates: []queryspec.Predicate{f.pred(last, `$["enabled"]`, "eq", "true")}}
				for i := 1; i < n; i++ {
					plan.Relations = append(plan.Relations, fmt.Sprintf("edge%d", i))
				}
				prefix := "How many distinct stage0 records are"
				if mode == "sum" {
					plan.SumField = f.fields["stage0"][`$["cost"]`]
					prefix = "What is the exact sum of cost, counting each stage0 record once, for stage0 records"
				}
				if mode == "records" {
					prefix = "Return the original stage0 records"
				}
				question := fmt.Sprintf("%s linked through every successive next-to-id relationship from stage0 through %s, where %s.enabled is true?", prefix, last, last)
				calls = 0
				started := time.Now()
				body := h.metadata("primary", "POST", "questions", map[string]any{"question": question}, 200)
				var out collectionapi.QuestionResult
				if json.Unmarshal(body, &out) != nil || out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != 2 || len(out.Result.Collections) != n || out.Discovery == nil || len(out.ExecutedQueries) != 1 {
					t.Fatalf("not an exact complete %d-collection answer: %s", n, body)
				}
				if mode == "sum" && (out.Result.Sum == nil || *out.Result.Sum != "9007199254741000") {
					t.Fatal("duplicate target inflated sum", string(body))
				}
				if mode == "records" {
					if len(out.Result.Records) != 2 {
						t.Fatal("wrong raw membership")
					}
					for i, r := range out.Result.Records {
						if r.ID != fmt.Sprintf("p%d", i+1) || r.Raw != originals[r.ID] {
							t.Fatal("raw identity/bytes changed")
						}
					}
				}
				assertQuestionReplay(t, h, out)
				t.Logf("question_policy live=%t collections=%d mode=%s exact=true calls=%d elapsed_ms=%d", live, n, mode, calls, time.Since(started).Milliseconds())
				if !live {
					// Explicit scope remains optional and must preserve the same plan.
					scoped := []collectionapi.QuestionScope{}
					for _, c := range scope {
						scoped = append(scoped, collectionapi.QuestionScope{Collection: c})
					}
					body = h.metadata("primary", "POST", "questions", map[string]any{"question": question, "scope": scoped, "limits": map[string]int{"rows": 1}}, 200)
					out = collectionapi.QuestionResult{}
					if mode != "records" {
						if json.Unmarshal(body, &out) != nil || out.Result == nil || out.Result.Count != 2 {
							t.Fatal("response cap truncated aggregate inputs", string(body))
						}
					} else {
						if json.Unmarshal(body, &out) != nil || out.Page == nil || !out.Page.PageComplete || !out.Page.HasMore || out.Page.Returned != 1 || out.Page.Records[0].ID != "p1" || out.Page.Records[0].Raw != originals["p1"] {
							t.Fatal("oversized answer did not page", string(body))
						}
						before := calls
						b := h.expect("primary", out.Page.CursorCollection, "POST", "/queries/pages/continue", map[string]string{"cursor": out.Page.NextCursor}, "", 200)
						var last collectionapi.RecordPage
						if json.Unmarshal(b, &last) != nil || !last.PageComplete || last.HasMore || last.Returned != 1 || last.Records[0].ID != "p2" || last.Records[0].Raw != originals["p2"] || calls != before {
							t.Fatal("wide query continuation incorrect", string(b))
						}
						// Question-only discovery must forward the optional paging port
						// through its compatibility/meaning guard, not lose capability.
						body = h.metadata("primary", "POST", "questions", map[string]any{"question": question, "limits": map[string]int{"rows": 1}}, 200)
						out = collectionapi.QuestionResult{}
						if json.Unmarshal(body, &out) != nil || out.Page == nil || out.Discovery == nil || !out.Page.HasMore || out.Page.Records[0].Raw != originals["p1"] {
							t.Fatal("discovery did not preserve paging", string(body))
						}
						before = calls
						b = h.expect("primary", out.Page.CursorCollection, "POST", "/queries/pages/continue", map[string]string{"cursor": out.Page.NextCursor}, "", 200)
						if json.Unmarshal(b, &last) != nil || last.HasMore || last.Returned != 1 || last.Records[0].Raw != originals["p2"] || calls != before {
							t.Fatal("discovery continuation changed data/calls", string(b))
						}
					}
				}
			})
			if t.Failed() {
				return
			} // finite diagnostic, not repeat-until-green
		}
	}
}
