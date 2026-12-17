package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

type focusedMeaning struct{ *discoveryMeaning }

func (m focusedMeaning) Relations(ctx context.Context, tenant string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	if q.Collection != "things" && q.Collection != "related" {
		return schemacatalog.RelationPage{}, nil
	}
	return m.discoveryMeaning.Relations(ctx, tenant, q)
}

func TestDiscoveryPreparationFocusPreservesCatalog(t *testing.T) {
	known := map[string]int64{"things": 7, "related": 7}
	for i := 0; i < 20; i++ {
		known[fmt.Sprintf("other%d", i)] = 7
	}
	before := maps.Clone(known)
	inspections := []discoveryInspection{{Collection: "things", Relations: []QuestionRelation{questionRelation(pathRelation())}}}
	focus, used := discoveryPreparationFocus(known, inspections, 8)
	if !used || !reflect.DeepEqual(focus, map[string]int64{"things": 7, "related": 7}) || !maps.Equal(known, before) {
		t.Fatal("focus selected or modified the full catalog", focus)
	}
	// No prefix truncation of a higher-degree neighborhood, and unknown
	// endpoints never become published candidates merely by being mentioned.
	for _, name := range []string{"other0", "unpublished"} {
		r := questionRelation(pathRelation())
		r.Definition.Right.Collection = name
		inspections[0].Relations = append(inspections[0].Relations, r)
	}
	focus, used = discoveryPreparationFocus(known, inspections, 2)
	if used || !maps.Equal(focus, known) {
		t.Fatal("overfull neighborhood silently truncated")
	}
	focus, used = discoveryPreparationFocus(known, inspections, 8)
	if !used || len(focus) != 3 || focus["unpublished"] != 0 {
		t.Fatal("unverified endpoint admitted")
	}
}

func TestDiscoveryFocusedPreparationKeepsOtherCandidatesSelectable(t *testing.T) {
	for _, outside := range []bool{false, true} {
		t.Run(fmt.Sprint("outside=", outside), func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}
			var cards []schemacatalog.CollectionCard
			for i := 0; i < 20; i++ {
				cards = append(cards, schemacatalog.CollectionCard{Collection: fmt.Sprintf("other%02d", i), Generation: 7})
			}
			cards[0].Collection = "things"
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					var meta discoveryContext
					if json.Unmarshal(body, &meta) != nil || meta.QueryMetadata == nil || len(meta.QueryMetadata.Collections) != 2 || !reflect.DeepEqual(meta.Candidates, cards) {
						t.Fatal("focused schemas missing or catalog pruned", string(body))
					}
					branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
					var queryIDs, selectIDs []string
					var enumValues func(map[string]any) []string
					enumValues = func(node map[string]any) []string {
						if values, ok := node["enum"].([]string); ok {
							return values
						}
						if values, ok := node["enum"].([]any); ok {
							out := make([]string, 0, len(values))
							for _, value := range values {
								if text, ok := value.(string); ok {
									out = append(out, text)
								}
							}
							return out
						}
						ref, _ := node["$ref"].(string)
						name := strings.TrimPrefix(ref, "#/$defs/")
						definition, _ := schema["$defs"].(map[string]any)[name].(map[string]any)
						if definition == nil {
							return nil
						}
						return enumValues(definition)
					}
					for _, b := range branches {
						props := b.(map[string]any)["properties"].(map[string]any)
						action := props["action"].(map[string]any)["enum"].([]string)[0]
						if action == "query" || action == "select" {
							ids := enumValues(props["collections"].(map[string]any)["items"].(map[string]any))
							if action == "query" {
								queryIDs = ids
							} else {
								selectIDs = ids
							}
						}
					}
					if len(selectIDs) != 21 || !reflect.DeepEqual(queryIDs, []string{"related", "things"}) {
						t.Fatal("selection or execution scope changed", queryIDs, selectIDs)
					}
					if outside {
						return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "other01"}), nil
					}
				}
				return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which source?"}), nil
			}))
			s.options.Meaning = focusedMeaning{m}
			s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
				return schemacatalog.NavigationPage{Cards: cards, Coverage: "published_schemas_only", SemanticCoverage: "unavailable"}, nil
			})
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Compare populations"}`, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			wantCalls := 1
			if outside {
				wantCalls++
			}
			if w.Code != 200 || out.Reason != "ambiguous_request" || calls != wantCalls || p.executions != 0 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}
