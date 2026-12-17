package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func discoveryProposal(d discoveryDecision) []byte {
	b, _ := json.Marshal(discoveryEnvelope{Version: discoveryVersion, Decision: d})
	return b
}

func TestDiscoveryQuestionTermsPreserveUserConceptsAndIdentifiers(t *testing.T) {
	got := discoveryQuestionTerms("Which managed laptops have complianceState false and insuredCents above 9000?", 8)
	want := []string{"managed", "laptops", "compliance", "state", "false", "insured", "cents", "9000"}
	if !reflect.DeepEqual(got, want) {
		t.Fatal(got, want)
	}
}

func TestExactCollectionTokensAreBoundedToIdentifierShapes(t *testing.T) {
	got := exactCollectionTokens("Compare intune_devices with node07 and crowdstrike-hosts; ignore deviceName and version 8.6.2.", 2)
	if !reflect.DeepEqual(got, []string{"intune_devices", "node07"}) {
		t.Fatal("unexpected exact collection candidates", got)
	}
	if got := exactCollectionTokens("ordinary users and deviceName fields", 8); len(got) != 0 {
		t.Fatal("plain prose or camelCase fields became exact collection probes", got)
	}
	got = exactCollectionTokens("Connect node00 through node03.", 8)
	if !reflect.DeepEqual(got, []string{"node00", "node01", "node02", "node03"}) {
		t.Fatal("explicit numeric collection range not expanded", got)
	}
}

func TestDeterministicApprovedPathScopeUnionsACompleteTree(t *testing.T) {
	ref := func(id string) discoveryMeaningRef { return discoveryMeaningRef{ID: id, Revision: 2} }
	paths := []QuestionRelationPath{
		{Collections: []string{"node00", "node01"}, Relations: []discoveryMeaningRef{ref("edge01")}},
		{Collections: []string{"node00", "node02"}, Relations: []discoveryMeaningRef{ref("edge02")}},
		{Collections: []string{"node00", "node01", "node03"}, Relations: []discoveryMeaningRef{ref("edge01"), ref("edge03")}},
	}
	got := deterministicApprovedPathScope([]string{"node00", "node01", "node02", "node03"}, paths, 4)
	if !reflect.DeepEqual(got, []string{"node00", "node01", "node02", "node03"}) {
		t.Fatal("complete tree was not selected", got)
	}
	paths = append(paths, QuestionRelationPath{Collections: []string{"node02", "node03"}, Relations: []discoveryMeaningRef{ref("cycle")}})
	if got := deterministicApprovedPathScope([]string{"node00", "node01", "node02", "node03"}, paths, 4); got != nil {
		t.Fatal("cyclic union selected as deterministic tree", got)
	}
}

func TestDiscoverySchemaBindsKnownIDsAndCursors(t *testing.T) {
	schema := discoverySchema(map[string]int64{"things": 7}, []DiscoverySearch{{Page: schemacatalog.CollectionPage{NextCollection: "things"}}}, nil)
	branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
	search := branches[0].(map[string]any)["properties"].(map[string]any)["search"].(map[string]any)["properties"].(map[string]any)
	cursors := search["after_collection"].(map[string]any)["enum"].([]string)
	if len(cursors) != 2 || cursors[0] != "" || cursors[1] != "things" {
		t.Fatal(cursors)
	}
	ids := branches[1].(map[string]any)["properties"].(map[string]any)["collection"].(map[string]any)["enum"].([]string)
	if len(ids) != 1 || ids[0] != "things" {
		t.Fatal(ids)
	}
}

func TestDiscoveryTagFiltersRequireExplicitCallerVocabulary(t *testing.T) {
	schema := discoverySchema(nil, nil, nil)
	constrainDiscoveryTagSearch(schema, "Which managed endpoints are in inventory?")
	branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
	search := branches[0].(map[string]any)["properties"].(map[string]any)["search"].(map[string]any)["properties"].(map[string]any)
	if got := search["tags"].(map[string]any)["maxItems"]; got != 0 {
		t.Fatal("speculative tags remained available", got)
	}
	if questionAuthorizesCollectionTags("Which managed endpoints are in inventory?", []string{"endpoint", "inventory"}) {
		t.Fatal("ordinary entity words authorized exact tag filters")
	}
	if !questionAuthorizesCollectionTags("Count collections tagged endpoint and inventory.", []string{"endpoint", "inventory"}) {
		t.Fatal("literal caller tags were rejected")
	}
	if questionAuthorizesCollectionTags("Count collections tagged endpoint.", []string{"endpoint", "inventory"}) {
		t.Fatal("an unmentioned tag was authorized")
	}
	if questionAuthorizesCollectionTags("Count reporting energy meter readings using the meter label.", []string{"energy", "meter"}) {
		t.Fatal("a data-field label authorized exact collection tags")
	}
	if !questionAuthorizesCollectionTags("Count collections with collection labels endpoint and inventory.", []string{"endpoint", "inventory"}) {
		t.Fatal("explicit collection labels were rejected")
	}
	if !validDiscoverySearchShape(schemacatalog.CollectionSearch{FieldText: "managed"}) ||
		!validDiscoverySearchShape(schemacatalog.CollectionSearch{Text: "business term", DescriptionText: "original"}) ||
		validDiscoverySearchShape(schemacatalog.CollectionSearch{FieldText: "enabled,managed"}) {
		t.Fatal("literal discovery search guard changed")
	}
	explicit := discoverySchema(nil, nil, nil)
	constrainDiscoveryTagSearch(explicit, "Count collections tagged endpoint.")
	branches = explicit["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
	search = branches[0].(map[string]any)["properties"].(map[string]any)["search"].(map[string]any)["properties"].(map[string]any)
	if got := search["tags"].(map[string]any)["maxItems"]; got != 64 {
		t.Fatal("explicit tag search was constrained", got)
	}
}

func TestDiscoverySchemaOffersOnlyUsefulActions(t *testing.T) {
	for _, tc := range []struct {
		name        string
		known       map[string]int64
		inspected   map[string]bool
		actions     []string
		inspectable []string
	}{
		{"initial", nil, nil, []string{"search", "abstained"}, nil},
		{"uninspected", map[string]int64{"a": 1, "b": 2}, nil, []string{"search", "inspect", "select", "abstained"}, []string{"a", "b"}},
		{"neighbor still needs inspection", map[string]int64{"a": 1, "b": 2}, map[string]bool{"a": true}, []string{"search", "inspect", "select", "abstained"}, []string{"b"}},
		{"all inspected still permits missing entity search", map[string]int64{"a": 1}, map[string]bool{"a": true}, []string{"search", "select", "abstained"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := discoverySchema(tc.known, nil, tc.inspected)
			branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
			var actions []string
			for _, branch := range branches {
				props := branch.(map[string]any)["properties"].(map[string]any)
				action := props["action"].(map[string]any)["enum"].([]string)[0]
				actions = append(actions, action)
				if action == "inspect" && !reflect.DeepEqual(props["collection"].(map[string]any)["enum"], tc.inspectable) {
					t.Fatal("inspection offered completed or unknown work", props)
				}
				if action == "select" {
					ids := props["collections"].(map[string]any)["items"].(map[string]any)["enum"].([]string)
					if len(ids) != len(tc.known) {
						t.Fatal("inspection changed selectable scope", ids)
					}
				}
			}
			if !reflect.DeepEqual(actions, append(tc.actions, "resolve")) {
				t.Fatal(actions, tc.actions)
			}
		})
	}
}

func TestDiscoveryHandoffStillValidatesQueryFields(t *testing.T) {
	for _, invented := range []bool{false, true} {
		t.Run(map[bool]string{false: "inferred field", true: "invented field"}[invented], func(t *testing.T) {
			p, id := questionFixture(t)
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				switch calls {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
				case 2:
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				default:
					if !strings.Contains(string(body), id) {
						t.Error("final planner did not receive inferred fields")
					}
					field := id
					if invented {
						field = strings.Repeat("f", 64)
					}
					return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: field, Op: "eq", Value: json.RawMessage(`9007199254740993`)}}}), nil
				}
			}))
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || calls != 3 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
			if invented {
				if out.Reason != "invalid_proposal" || p.executions != 0 || out.Result != nil || len(out.ExecutedQueries) != 0 {
					t.Fatal("scope handoff bypassed query validation", w.Body.String())
				}
			} else if out.Status != "answered" || p.executions != 1 {
				t.Fatal(w.Body.String(), p.executions)
			}
		})
	}
}

type navigationReaderFunc func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error)

func (f navigationReaderFunc) NavigationCandidates(ctx context.Context, tenant string, search schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
	return f(ctx, tenant, search)
}

func TestDiscoveryUsesSnapshotRankedCandidatesWithoutCatalogPaging(t *testing.T) {
	p, _ := questionFixture(t)
	calls, reads := 0, 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			if !strings.Contains(string(body), `"candidates":[{"collection":"things","generation":7`) || !strings.Contains(string(body), `"semantic_coverage":"unavailable"`) {
				t.Fatalf("candidate evidence absent: %s", body)
			}
			return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
		}
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
	}))
	s.options.Navigation = navigationReaderFunc(func(_ context.Context, tenant string, search schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		reads++
		if tenant != "tenant" || search.Limit != discoveryPreparationCandidates || !reflect.DeepEqual(search.Terms, []string{"things"}) {
			t.Fatalf("navigation request tenant=%q search=%+v", tenant, search)
		}
		return schemacatalog.NavigationPage{
			Cards: []schemacatalog.CollectionCard{{
				Collection: "things", Generation: 7, Score: 20,
				Matches: []schemacatalog.NavigationMatch{{Kind: "collection", Text: "things"}},
			}},
			Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
		}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Fatal("ranked candidate unexpectedly paged collection catalog")
		return schemacatalog.CollectionPage{}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	// Ranking is advisory evidence captured once. Selected schema, fields,
	// meaning and relationships retain their separate execution-time guards.
	if w.Code != 200 || p.executions != 1 || calls != 2 || reads != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, reads, p.executions)
	}
}

func TestDiscoveryIntentRunsBeforeCatalogRetrieval(t *testing.T) {
	p, _ := questionFixture(t)
	plannerCalls, intentCalls := 0, 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
		plannerCalls++
		if plannerCalls == 1 {
			return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
		}
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
	}))
	s.options.IntentPlanner = proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
		intentCalls++
		if strings.Contains(string(body), "candidates") || !strings.Contains(instructions, "never an answer") {
			t.Fatal("intent step saw catalog evidence", string(body))
		}
		raw, _ := json.Marshal(retrievalIntentEnvelope{Version: retrievalIntentVersion, Intent: RetrievalIntent{
			OutputEntity: "managed things", AttributeConcepts: []string{"health state"},
		}})
		return raw, nil
	})
	s.options.Navigation = navigationReaderFunc(func(_ context.Context, _ string, search schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		if !reflect.DeepEqual(search.Terms, []string{"managed", "health", "thing", "state"}) {
			t.Fatal("retrieval did not use intent concepts", search.Terms)
		}
		return schemacatalog.NavigationPage{
			Cards:    []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}},
			Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
		}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Fatal("intent-ranked candidate unexpectedly paged catalog")
		return schemacatalog.CollectionPage{}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 200 || intentCalls != 1 || plannerCalls != 2 || p.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), intentCalls, plannerCalls, p.executions)
	}
}

type pathMeaning struct{ questionMeaning }

func pathRelation() schemacatalog.DeclaredRelation {
	return schemacatalog.DeclaredRelation{
		ID: "things-related", Revision: 2, State: "approved", Actor: "user",
		Definition: schemacatalog.RelationDefinition{
			Left:  schemacatalog.RelationEndpoint{Collection: "things", Generation: 7},
			Right: schemacatalog.RelationEndpoint{Collection: "related", Generation: 7},
			Pairs: []schemacatalog.RelationPair{{Left: "left-field", Right: "right-field", Type: "string"}},
		},
		Bindings: []schemacatalog.RelationBinding{{
			Left:  schemacatalog.Reference{Path: []string{"left"}, Type: "string"},
			Right: schemacatalog.Reference{Path: []string{"right"}, Type: "string"},
		}},
	}
}
func (m *pathMeaning) Relations(_ context.Context, _ string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	r := pathRelation()
	if (in.Collection == "things" || in.Collection == "related") && in.AfterID == "" {
		page.Relations = []schemacatalog.DeclaredRelation{r}
	}
	return page, nil
}
func (m *pathMeaning) Relation(context.Context, string, string) (schemacatalog.DeclaredRelation, error) {
	return pathRelation(), nil
}

func TestDiscoveryFindsApprovedPathWithoutWalkingRelationPagesInModel(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "find_path", From: "things", To: "related"}), nil
		}
		if !strings.Contains(string(body), `"relationship_paths":[{`) ||
			!strings.Contains(string(body), `"collections":["things","related"]`) ||
			!strings.Contains(string(body), `"approved_relation_refs":[{"id":"things-related","revision":2}]`) ||
			!strings.Contains(string(body), `"path_relations":[{`) ||
			!strings.Contains(string(body), `"definition":{"left":{"collection":"things"`) {
			t.Fatalf("approved path absent: %s", body)
		}
		return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "unsupported_request", Clarification: "Path retrieval verified."}), nil
	}))
	s.options.Meaning = &pathMeaning{questionMeaning: questionMeaning{revision: 1}}
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		return schemacatalog.NavigationPage{
			Cards:    []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}, {Collection: "related", Generation: 7}},
			Coverage: "published_schemas_only", SemanticCoverage: "unavailable",
		}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Fatal("direct approved path unexpectedly searched catalog")
		return schemacatalog.CollectionPage{}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 200 || calls != 2 || p.executions != 0 || !strings.Contains(w.Body.String(), `"reason":"unsupported_request"`) {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
}

type discoveryChangingCatalog struct {
	Catalog
	calls int
}

func (c *discoveryChangingCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	g, err := c.Catalog.Schema(ctx, col, after)
	c.calls++
	if c.calls > 1 {
		g.Generation++
	}
	return g, err
}

// The header advances but the catalog entries and field page do not. This is an
// inconsistent publication, not a compatible complete write (covered separately).
func TestDiscoveryRejectsInconsistentPublicationBetweenSelectionAndPlanning(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}), nil
		}
		return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
	}))
	s.catalog = &discoveryChangingCatalog{Catalog: p}
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 409 || calls != 2 || p.executions != 0 {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
}

type discoveryMeaning struct {
	questionMeaning
	revoked bool
}

func (m *discoveryMeaning) Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	r, _ := m.Relation(context.Background(), "", "")
	return schemacatalog.RelationPage{Relations: []schemacatalog.DeclaredRelation{r}}, nil
}
func (m *discoveryMeaning) Relation(context.Context, string, string) (schemacatalog.DeclaredRelation, error) {
	state := "approved"
	if m.revoked {
		state = "revoked"
	}
	return schemacatalog.DeclaredRelation{ID: "link", Revision: 2, State: state, Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "things"}, Right: schemacatalog.RelationEndpoint{Collection: "related"}}}, nil
}
func TestDiscoveryApprovedNeighborAndRevocation(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		t.Run(map[bool]string{false: "neighbor", true: "revoked"}[revoke], func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}
			step, reads := 0, 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				step++
				switch step {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
				case 2:
					if !strings.Contains(string(b), `"related_collections":[{"collection":"related","generation":7}]`) {
						t.Error("missing verified neighbor")
					}
					m.revoked = revoke
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				default:
					return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
				}
			}))
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				reads++
				if in.ExactCollection != "" {
					in.Text = in.ExactCollection
				}
				if tenant != "tenant" {
					t.Error("tenant escaped")
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: in.Text, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if revoke {
				if w.Code != 409 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			} else if w.Code != 200 || p.executions != 1 || reads != 16 || step != 3 || !strings.Contains(w.Body.String(), `"prefetched":["things"]`) {
				t.Fatal(w.Code, w.Body.String(), reads)
			}
		})
	}
}

func TestDiscoveryProviderProtocols(t *testing.T) {
	for _, backend := range []string{"openai", "llama_cpp"} {
		for _, retryIncomplete := range []bool{false, true} {
			name := backend
			if retryIncomplete {
				name += "-retry-incomplete"
			}
			t.Run(name, func(t *testing.T) {
				calls := 0
				model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					calls++
					var wire map[string]json.RawMessage
					if json.NewDecoder(r.Body).Decode(&wire) != nil {
						t.Error("invalid request")
					}
					b, _ := json.Marshal(wire)
					if calls <= 2 && !strings.Contains(string(b), "collection-discovery-v1") {
						t.Error("missing discovery schema/context")
					}
					if retryIncomplete && calls == 1 {
						if backend == "openai" {
							json.NewEncoder(w).Encode(map[string]any{"status": "incomplete", "output": []any{}})
						} else {
							json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "length", "message": map[string]any{"role": "assistant", "content": ""}}}})
						}
						return
					}
					step := calls
					if retryIncomplete {
						step--
					}
					var proposal []byte
					switch step {
					case 1:
						proposal = discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}})
					case 2:
						plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
						proposal = discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan})
					default:
						proposal = queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left"})
					}
					if backend == "openai" {
						json.NewEncoder(w).Encode(map[string]any{"status": "completed", "output": []any{map[string]any{"type": "message", "role": "assistant", "status": "completed", "content": []any{map[string]any{"type": "output_text", "text": string(proposal)}}}}})
					} else {
						json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": string(proposal)}}}})
					}
				}))
				defer model.Close()
				provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: backend, BaseURL: model.URL + "/v1", Model: "fixture", APIKey: "fixture", AllowRemote: true})
				if err != nil {
					t.Fatal(err)
				}
				p, _ := questionFixture(t)
				s := questionServer(t, p, provider)
				s.options.Meaning = &questionMeaning{revision: 1}
				s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
					return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
				})
				w := request(s, "POST", "/v2/questions", discoverBody, nil)
				var out QuestionResult
				json.Unmarshal(w.Body.Bytes(), &out)
				wantCalls := 2
				if retryIncomplete {
					wantCalls++
				}
				// attempts counts semantic planner calls. An identical transport
				// replay for an incomplete provider response is deliberately not a
				// second inference/navigation turn.
				if w.Code != 200 || out.Status != "answered" || calls != wantCalls || out.Attempts != 2 || out.Result == nil || out.Result.Count != 42 || out.Discovery == nil || !out.Discovery.CombinedPlanning || len(out.Discovery.Prefetched) != 1 {
					t.Fatal(w.Code, w.Body.String(), calls)
				}
			})
		}
	}
}

func TestDiscoveryContinuationAndChangedMeaning(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "continuation", true: "changed-meaning"}[changed], func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &questionMeaning{revision: 1}
			step := 0
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				step++
				switch step {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 1}}), nil
				case 2:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 1, AfterCollection: "a"}}), nil
				case 3:
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "things"}), nil
				case 4:
					if changed {
						m.revision = 2
					}
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				default:
					return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
				}
			}))
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if in.AfterCollection == "" {
					page.Collections[0].Collection = "a"
					page.NextCollection = "a"
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if changed {
				if w.Code != 409 || p.executions != 0 || strings.Contains(w.Body.String(), "executed_queries") {
					t.Fatal(w.Code, w.Body.String())
				}
			} else if w.Code != 200 || p.executions != 1 {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
}

const discoverBody = `{"question":"How many things?","discover":true,"limits":{"rows":100,"bytes":100000}}`

func TestQuestionDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		decisions                 []discoveryDecision
		reason                    string
		status, calls, executions int
		pageChange                bool
		providerFail              bool
	}{
		{name: "search select execute", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}, {Action: "select", Collections: []string{"things"}}}, status: 200, calls: 3, executions: 1},
		{name: "inspect", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}, {Action: "inspect", Collection: "things"}, {Action: "select", Collections: []string{"things"}}}, status: 200, calls: 4, executions: 1},
		{name: "invented scope", decisions: []discoveryDecision{{Action: "select", Collections: []string{"things"}}}, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "invented tag corrected", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Tags: []string{"things"}}}, {Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}, {Action: "select", Collections: []string{"things"}}}, status: 200, calls: 4, executions: 1},
		{name: "invented tag repeated", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Tags: []string{"things"}}}, {Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Tags: []string{"things"}}}}, status: 200, calls: 2, reason: "invalid_proposal"},
		{name: "invented inspection", decisions: []discoveryDecision{{Action: "inspect", Collection: "outside"}}, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "invented cursor", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, AfterCollection: "skip"}}}, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "oversized page", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 21}}}, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "duplicate selection", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}, {Action: "select", Collections: []string{"things", "things"}}}, status: 200, calls: 2, reason: "invalid_proposal"},
		{name: "repeated search", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}, {Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}}, status: 200, calls: 2, reason: "metadata_budget"},
		// A permanently inconsistent index now stops during preparation, without
		// spending a second model call. Conflict/no execution remain mandatory.
		{name: "stale discovery", decisions: []discoveryDecision{{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}, {Action: "select", Collections: []string{"things"}}}, pageChange: true, status: 409, calls: 1},
		{name: "exhaustive unsupported", decisions: []discoveryDecision{{Action: "abstained", Reason: "insufficient_context", Clarification: "Specify a collection."}}, status: 200, calls: 1, reason: "insufficient_context"},
		{name: "provider outage", providerFail: true, status: 200, calls: 1, reason: "provider_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := questionFixture(t)
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				if strings.Contains(string(body), "private-snapshot") || strings.Contains(string(body), "never_send_sample") {
					t.Error("private metadata leaked")
				}
				if tc.providerFail {
					return nil, errors.New("private-provider-error")
				}
				if calls <= len(tc.decisions) {
					if instructions != discoveryInstructions && instructions != discoveryQueryInstructions {
						t.Error("wrong discovery instructions")
					}
					var meta discoveryContext
					if json.Unmarshal(body, &meta) != nil || meta.ScopePolicy != discoveryScopePolicy || meta.Exhaustive || meta.Coverage != "published_schemas_only" {
						t.Error("missing published-candidate scope contract")
					}
					return discoveryProposal(tc.decisions[calls-1]), nil
				}
				if instructions != questionInstructions {
					t.Error("changed final planner prompt")
				}
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
			}))
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" {
					t.Error("tenant escaped")
				}
				generation := int64(7)
				if tc.pageChange {
					generation = 6
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if w.Code != tc.status || calls != tc.calls || p.executions != tc.executions || strings.Contains(w.Body.String(), "private-provider-error") {
				t.Fatal(w.Code, w.Body.String(), calls, p.executions)
			}
			if tc.status != 200 {
				if strings.Contains(w.Body.String(), "executed_queries") {
					t.Fatal("failed discovery released query")
				}
				return
			}
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Reason != tc.reason || out.Attempts != calls || out.Discovery == nil || out.Discovery.Exhaustive || out.Discovery.Coverage != "published_schemas_only" || out.Discovery.ScopePolicy != discoveryScopePolicy {
				t.Fatal(w.Body.String())
			}
			if tc.executions == 1 && (out.Result == nil || out.Result.Count != 42 || len(out.ExecutedQueries) != 1 || len(out.Discovery.SelectedScope) != 1) {
				t.Fatal(w.Body.String())
			}
			if tc.executions == 0 && (out.Result != nil || len(out.ExecutedQueries) != 0) {
				t.Fatal("refusal returned data", w.Body.String())
			}
		})
	}
}

func TestDiscoveryDecodeRejectsConflictingOrAmbiguousDecisions(t *testing.T) {
	for _, raw := range []string{
		`{"version":"collection-discovery-v1","decision":{"action":"select","collections":["things"],"reason":""}}`,
		`{"version":"collection-discovery-v1","decision":{"action":"search","action":"select","collections":["things"]}}`,
		`{"version":"collection-discovery-v1","decision":{"Action":"select","collections":["things"]}}`,
		`{"version":"collection-discovery-v1","decision":{"action":"select","collections":["things"]},"tenant":"other"}`,
		`{"version":"collection-discovery-v1","decision":{"action":"resolve","collection":"things","collections":["things"]}}`,
		`{"version":"collection-discovery-v1","decision":{"action":"resolve","collection":"things","search":{"limit":1}}}`,
	} {
		if _, ok := decodeDiscovery([]byte(raw)); ok {
			t.Fatal("ambiguous decision accepted", raw)
		}
	}
}

func TestDiscoveryCallAndContextBudgets(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(map[bool]string{false: "calls", true: "context"}[large], func(t *testing.T) {
			p, _ := questionFixture(t)
			calls, reads := 0, 0
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: strings.Repeat("a", calls)}}), nil
			}))
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				reads++
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if !large {
					page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
				}
				if large {
					for i := 0; i < 20; i++ {
						page.Collections = append(page.Collections, schemacatalog.CollectionEntry{Collection: string(rune('A'+i)) + strings.Repeat("x", 4000), Generation: 1})
					}
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			want := discoveryCalls
			if large {
				want = 1
			}
			wantReads := want * want // admitted searches plus bounded pre/post-call replay
			if large {
				wantReads = 2 // recheck before rejecting the next oversized context
			}
			if w.Code != 200 || out.Reason != "metadata_budget" || calls != want || reads != wantReads || p.executions != 0 {
				t.Fatal(w.Code, w.Body.String(), calls, reads)
			}
		})
	}
}

func TestDiscoveryEmptySearchBudgetAndRecovery(t *testing.T) {
	for _, recover := range []bool{false, true} {
		t.Run(map[bool]string{false: "bounded-refusal", true: "second-search-finds-scope"}[recover], func(t *testing.T) {
			p, _ := questionFixture(t)
			calls, reads := 0, 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls <= 2 {
					var meta discoveryContext
					if json.Unmarshal(body, &meta) != nil || meta.EmptySearchesRemaining != discoveryEmptySearches-calls+1 {
						t.Fatal("empty-search budget missing", string(body))
					}
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, FieldText: strings.Repeat("field", calls)}}), nil
				}
				if calls == 3 {
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				}
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
			}))
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				reads++
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if recover && q.FieldText == "fieldfield" {
					page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			wantReads := 4
			if recover {
				wantReads = 18
			}
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || w.Code != 200 || reads != wantReads || out.Discovery == nil || out.Discovery.Exhaustive || len(out.Discovery.Searches) != 2 {
				t.Fatal(w.Code, w.Body.String(), calls, reads)
			}
			if recover {
				if calls != 4 || p.executions != 1 || out.Status != "answered" || out.Result == nil || out.Result.Count != 42 {
					t.Fatal("second search must still execute", w.Body.String(), calls)
				}
			} else if calls != 2 || p.executions != 0 || out.Status != "abstained" || out.Reason != "insufficient_context" || out.Result != nil || len(out.ExecutedQueries) != 0 {
				t.Fatal("empty retrieval must not become a data answer", w.Body.String(), calls)
			}
		})
	}
}

func TestDiscoveryRequestModeAndCancellation(t *testing.T) {
	p, _ := questionFixture(t)
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		t.Error("unexpected provider call")
		return nil, nil
	}))
	for _, body := range []string{strings.Replace(discoverBody, `"discover":true`, `"discover":true,"scope":[{"collection":"things"}]`, 1), strings.Replace(discoverBody, `"discover":true`, `"discover":false`, 1)} {
		if w := request(s, "POST", "/v2/questions", body, nil); w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if w := request(s, "POST", "/v2/questions", discoverBody, nil); w.Code != 422 {
		t.Fatal(w.Code, w.Body.String())
	}
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Error("unexpected search")
		return schemacatalog.CollectionPage{}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.discoverAnswer(ctx, "tenant", QuestionRequest{Question: "q"}, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
