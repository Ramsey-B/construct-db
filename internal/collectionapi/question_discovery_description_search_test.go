package collectionapi

import (
	"context"
	"encoding/json"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryCollectionDescriptionSearch(t *testing.T) {
	for _, mode := range []string{"answer", "no-fence", "new-note", "after-execution", "changed-filter"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &pagedMeaning{revision: 0}
			calls, reads := 0, 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, _ []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
					filter := branches[0].(map[string]any)["properties"].(map[string]any)["search"].(map[string]any)["properties"].(map[string]any)["description_text"].(map[string]any)
					_, restricted := filter["enum"]
					if restricted != (mode == "no-fence") {
						t.Fatal("incorrect capability", filter)
					}
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "oxygen"}}), nil
				}
				if mode == "changed-filter" {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 1, DescriptionText: "temperature", AfterCollection: "things"}}), nil
				}
				plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
			}))
			if mode != "no-fence" {
				s.options.Meaning = m
			}
			if mode == "after-execution" {
				s.executor = descriptionMutationExecutor{Executor: p, meaning: m}
			}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				reads++
				if tenant != "tenant" || q.DescriptionText != "oxygen" {
					t.Fatal("search contract", q)
				}
				if mode == "new-note" {
					m.revision++
				}
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if mode == "changed-filter" {
					page.NextCollection = "things"
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer":
				if w.Code != 200 || out.Status != "answered" || p.executions != 1 || out.Discovery.Searches[0].Request.DescriptionText != "oxygen" {
					t.Fatal(w.Code, w.Body.String())
				}
			case "no-fence", "changed-filter":
				if w.Code != 200 || out.Reason != "invalid_proposal" || p.executions != 0 || (mode == "no-fence" && reads != 0) || reads > 3 {
					t.Fatal(w.Code, w.Body.String(), reads)
				}
			default:
				if w.Code != 409 || out.Result != nil || len(out.ExecutedQueries) != 0 || (mode == "new-note" && p.executions != 0) {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}
