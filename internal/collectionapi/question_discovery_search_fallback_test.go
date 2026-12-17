package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryEmptyNameUsesGuardedMeaningFallback(t *testing.T) {
	for _, conjunction := range []bool{false, true} {
		for _, drift := range []bool{false, true} {
			t.Run(fmt.Sprintf("conjunction=%t/drift=%t", conjunction, drift), func(t *testing.T) {
				base, field := wideQuestionFixture(t)
				calls, mutated := 0, false
				s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
					calls++
					if calls == 1 {
						search := schemacatalog.CollectionSearch{Text: "business term", Limit: 20}
						if conjunction {
							search.DescriptionText = "original"
						}
						return discoveryProposal(discoveryDecision{Action: "search", Search: &search}), nil
					}
					var meta discoveryContext
					if json.Unmarshal(b, &meta) != nil || meta.QueryMetadata == nil || len(meta.Searches) != 2 || len(meta.Searches[0].Page.Collections) != 0 {
						t.Fatal("fallback lost original negative evidence or needed inference", string(b))
					}
					first, fallback := meta.Searches[0].Request, meta.Searches[1].Request
					if conjunction {
						if first.Text != "business term" || first.DescriptionText != "original" || fallback.Text != first.Text || fallback.DescriptionText != "" {
							t.Fatal("conjunction not preserved/broadened", meta.Searches)
						}
					} else if fallback.DescriptionText != "business term" || fallback.Text != "" {
						t.Fatal("name-only fallback changed", meta.Searches)
					}
					mutated = drift
					plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage("10")}}})
					return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
				}))
				s.catalog, s.options.Meaning = base, &pagedMeaning{revision: 1}
				s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
					page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
					match := q.DescriptionText != ""
					if conjunction {
						match = q.Text != "" && q.DescriptionText == ""
					}
					if match || mutated {
						page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
					}
					return page, nil
				})
				w := request(s, "POST", "/v2/questions", `{"question":"Count business term with zzReadings above 10"}`, nil)
				if calls != 2 || drift && (w.Code != 409 || base.executions != 0) || !drift && (w.Code != 200 || base.executions != 1) {
					t.Fatal(w.Code, w.Body.String(), calls, base.executions)
				}
			})
		}
	}
}

func TestDiscoveryEmptyFieldDescriptionUsesGuardedDescriptionFallback(t *testing.T) {
	base, _ := wideQuestionFixture(t)
	calls := 0
	s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Text: "billed retail", FieldText: "billed_amount", DescriptionText: "retail line items", Limit: 20}}), nil
		}
		var meta discoveryContext
		if json.Unmarshal(body, &meta) != nil || len(meta.Searches) != 3 {
			t.Fatal("fallback trace missing", string(body))
		}
		first, fallback, term := meta.Searches[0], meta.Searches[1], meta.Searches[2]
		if first.Request.Text != "billed retail" || first.Request.FieldText != "billed_amount" || first.Request.DescriptionText != "retail line items" || len(first.Page.Collections) != 0 ||
			fallback.Request.Text != "" || fallback.Request.FieldText != "" || fallback.Request.DescriptionText != "retail line items" || len(fallback.Page.Collections) != 0 ||
			term.Request.Text != "" || term.Request.FieldText != "" || term.Request.DescriptionText != "retail" || len(term.Page.Collections) != 1 {
			t.Fatal("field-description conjunction was not safely relaxed", meta.Searches)
		}
		return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "fixture stops after verifying recovery"}), nil
	}))
	s.catalog, s.options.Meaning = base, &pagedMeaning{revision: 1}
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
		if q.FieldText == "" && q.DescriptionText == "retail" {
			page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
		}
		return page, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"Total billed amount for retail line items"}`, nil)
	if w.Code != 200 || calls != 2 || base.executions != 0 {
		t.Fatal(w.Code, w.Body.String(), calls, base.executions)
	}
}

func TestDiscoveryOpaqueCollectionFieldRecovery(t *testing.T) {
	for _, drift := range []bool{false, true} {
		t.Run(fmt.Sprint("negative_drift=", drift), func(t *testing.T) {
			p, _ := questionFixture(t)
			calls, mutated := 0, false
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{DescriptionText: "work orders", Limit: 20}}), nil
				}
				var meta discoveryContext
				if json.Unmarshal(body, &meta) != nil || len(meta.Searches) != 4 ||
					meta.Searches[0].Request.DescriptionText != "work orders" || len(meta.Searches[0].Page.Collections) != 0 ||
					meta.Searches[1].Request.DescriptionText != "work" || len(meta.Searches[1].Page.Collections) != 0 ||
					meta.Searches[2].Request.DescriptionText != "order" || len(meta.Searches[2].Page.Collections) != 0 ||
					meta.Searches[3].Request.FieldText != "work" || len(meta.Searches[3].Page.Collections) != 1 || meta.Searches[3].Page.Collections[0].Collection != "c17" {
					t.Fatal("opaque recovery lost original search or required inference", string(body))
				}
				mutated = drift
				return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which source?"}), nil
			}))
			s.options.Meaning = &pagedMeaning{revision: 1}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" {
					t.Fatal("tenant changed", tenant)
				}
				page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
				if q.FieldText == "work" || mutated {
					page.Collections = []schemacatalog.CollectionEntry{{Collection: "c17", Generation: 7}}
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Find work orders"}`, nil)
			if calls != 2 || p.executions != 0 || !drift && w.Code != 200 || drift && w.Code != 409 {
				t.Fatal(w.Code, calls, w.Body.String())
			}
		})
	}
}

func TestDiscoveryOverSpecificDescriptionPhraseRecovery(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{DescriptionText: "editor application inventory entries", Limit: 20}}), nil
		}
		var meta discoveryContext
		if json.Unmarshal(body, &meta) != nil || meta.QueryMetadata == nil || len(meta.Searches) != 3 ||
			meta.Searches[0].Request.DescriptionText != "editor application inventory entries" || len(meta.Searches[0].Page.Collections) != 0 ||
			meta.Searches[1].Request.DescriptionText != "editor" || len(meta.Searches[1].Page.Collections) != 0 ||
			meta.Searches[2].Request.DescriptionText != "application" || len(meta.Searches[2].Page.Collections) != 1 || meta.Searches[2].Page.Collections[0].Collection != "things" {
			t.Fatal("description phrase recovery lost bounded trace or candidate", string(body))
		}
		plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		if tenant != "tenant" {
			t.Fatal("tenant changed", tenant)
		}
		page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
		if q.DescriptionText == "application" {
			page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
		}
		return page, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || calls != 2 || out.Status != "answered" || out.Result == nil || out.Result.Count != 42 || p.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
}
