package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type discoverySourceCatalog struct {
	Catalog
	changed string
}

func (c *discoverySourceCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	g, err := c.Catalog.Schema(ctx, col, after)
	if col.CollectionID == c.changed {
		g.Source = "changed-source"
	}
	return g, err
}

type discoveryAfterExecutor struct {
	Executor
	after func()
}

func (e discoveryAfterExecutor) Execute(ctx context.Context, col jsonprofile.Collection, q Query) (Result, error) {
	out, err := e.Executor.Execute(ctx, col, q)
	e.after()
	return out, err
}

func TestDiscoveryCombinedQueryAndFences(t *testing.T) {
	for _, mode := range []string{"answer", "invented-field", "unselected-collection", "changed-note", "revoked-unused-mapping", "changed-generation", "changed-unused-source", "post-execution-source", "post-execution-revocation"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			meaning := &discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}
			catalog := &discoverySourceCatalog{Catalog: p}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
				}
				if calls == 3 && (mode == "invented-field" || mode == "unselected-collection") {
					if !strings.Contains(string(body), "navigation_feedback") || !strings.Contains(string(body), "previous query proposal was rejected") {
						t.Fatal("bounded correction feedback missing", string(body))
					}
					plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
					return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
				}
				if calls != 2 {
					t.Fatal("unexpected combined planner call", calls)
				}
				var meta discoveryContext
				json.Unmarshal(body, &meta)
				wantCollections := 2
				if mode == "changed-generation" {
					wantCollections = 1
				}
				if meta.QueryMetadata == nil || len(meta.QueryMetadata.Collections) != wantCollections || instructions != discoveryQueryInstructions {
					t.Fatal("missing bounded query metadata", string(body))
				}
				encoded, _ := json.Marshal(schema)
				if len(encoded)+len(body)+len(instructions) > discoveryContextBytes || strings.Contains(string(body), "never_send_sample") || strings.Contains(string(body), "private-snapshot") {
					t.Fatal("budget or private metadata leak")
				}
				plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}
				switch mode {
				case "invented-field":
					plan.Predicates = []queryspec.Predicate{{Side: "things", Field: strings.Repeat("f", 64), Op: "eq", Value: json.RawMessage(`1`)}}
				case "unselected-collection":
					plan.Collection, plan.Output = "related", "related"
				case "changed-note":
					meaning.revision++
				case "revoked-unused-mapping":
					meaning.revoked = true
				case "changed-unused-source":
					catalog.changed = "related"
				}
				raw, _ := json.Marshal(plan)
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
			}))
			s.options.Meaning = meaning
			s.catalog = catalog
			if strings.HasPrefix(mode, "post-execution") {
				s.executor = discoveryAfterExecutor{Executor: p, after: func() {
					if mode == "post-execution-source" {
						catalog.changed = "related"
					} else {
						meaning.revoked = true
					}
				}}
			}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				id := in.Text
				if in.ExactCollection != "" {
					id = in.ExactCollection
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: id, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			// One candidate permits a deterministic generation drift after load.
			if mode == "changed-generation" {
				s.options.Meaning = nil
				s.catalog = &discoveryChangingCatalog{Catalog: p}
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if strings.HasPrefix(mode, "changed-") || mode == "revoked-unused-mapping" || strings.HasPrefix(mode, "post-execution") {
				wantExecutions := 0
				if strings.HasPrefix(mode, "post-execution") {
					wantExecutions = 1
				}
				if w.Code != 409 || p.executions != wantExecutions || strings.Contains(w.Body.String(), "executed_queries") {
					t.Fatal(w.Code, w.Body.String())
				}
				return
			}
			var out QuestionResult
			wantCalls := 2
			if mode == "invented-field" || mode == "unselected-collection" {
				wantCalls = 3
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || calls != wantCalls {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
			if out.Status != "answered" || out.Result.Count != 42 || out.Attempts != 2 || !out.Discovery.CombinedPlanning || len(out.Discovery.SelectedScope) != 1 || len(out.ExecutedQueries) != 1 || p.executions != 1 {
				if wantCalls == 3 && out.Attempts == 3 && out.Status == "answered" && out.Result.Count == 42 && out.Discovery.CombinedPlanning && len(out.Discovery.SelectedScope) == 1 && len(out.ExecutedQueries) == 1 && p.executions == 1 {
					return
				}
				t.Fatal(w.Body.String())
			}
		})
	}
}

func TestDiscoveryAuthorizedExamplesRequireFinalScopedPlanning(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		switch calls {
		case 1:
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
		case 2:
			if strings.Contains(string(body), "explicitly_granted_example") {
				t.Fatal("discovery metadata exposed model-authorized examples")
			}
			plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
			return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
		case 3:
			if instructions == discoveryQueryInstructions || !strings.Contains(string(body), "explicitly_granted_example") {
				t.Fatal("final scoped planner did not receive the authorized evidence", string(body))
			}
			return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
		default:
			t.Fatal("unexpected planner call", calls)
			return nil, nil
		}
	}))
	s.options.Meaning = &questionMeaning{revision: 1}
	s.options.Examples = &questionExamples{}
	s.options.AuthorizeExamples = func(_ *http.Request, _ jsonprofile.Collection, _ string, audience string) error {
		if audience == "model" {
			return nil
		}
		return errors.New("denied")
	}
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || calls != 3 || out.Status != "answered" || out.Result == nil || out.Result.Count != 42 || out.Discovery == nil || out.Discovery.CombinedPlanning || len(out.ExecutedQueries) != 1 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
}

func TestDiscoveryCombinedMetadataOverflowFallsBack(t *testing.T) {
	p, _ := questionFixture(t)
	p.page.NextPath = "more"
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}), nil
		}
		var meta discoveryContext
		json.Unmarshal(body, &meta)
		b, _ := json.Marshal(schema)
		if meta.QueryMetadata != nil || strings.Contains(string(b), `"query"`) {
			t.Fatal("partial metadata offered for execution")
		}
		// Ignore the output schema to prove independent server rejection.
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: json.RawMessage(`{"version":"join_tree_v1","collection":"things","output":"things","mode":"count"}`)}), nil
	}))
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"reason":"invalid_proposal"`) || p.executions != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
}
