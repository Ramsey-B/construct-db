package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryCompatibleWritesDoNotRepeatInference(t *testing.T) {
	for _, handoff := range []bool{false, true} {
		t.Run(fmt.Sprintf("handoff=%v", handoff), func(t *testing.T) {
			base, _ := questionFixture(t)
			ports := &movingQuestionPorts{questionPorts: base}
			calls := 0
			s := questionServer(t, base, proposalFunc(func(_ context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
				calls++
				ports.page.Generation++
				ports.page.Source = fmt.Sprintf("write-%d", calls)
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				}
				if handoff && calls == 2 {
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				}
				plan := queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}
				if handoff {
					return queryProposal(plan), nil
				}
				plan.Version, plan.Output = queryspec.JoinTreeV1, "things"
				raw, _ := json.Marshal(plan)
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
			}))
			s.catalog, s.executor = ports, ports
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" || q.ExactCollection != "things" {
					t.Fatal("scope escaped", tenant, q)
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: ports.page.Generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			// movingQuestionPorts validates legacy generation binding; tree results
			// are separately checked against the returned collection vector below.
			if !handoff {
				s.executor = base
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			want := 2
			if handoff {
				want = 3
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || calls != want || out.Attempts != want || base.executions != 1 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
			q := out.ExecutedQueries[0]
			generation := q.Generation
			if !handoff {
				generation = q.Collections[0].Generation
			}
			if generation != ports.page.Generation || out.Discovery.Searches[0].Page.Collections[0].Generation != 8 {
				t.Fatal("execution not current or original search provenance overwritten", w.Body.String())
			}
		})
	}
}

func TestDiscoverySchemaChangeGetsOneFreshPlanningPass(t *testing.T) {
	base, id := questionFixture(t)
	ports := &movingQuestionPorts{questionPorts: base}
	calls := 0
	s := questionServer(t, base, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 || calls == 3 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, FieldText: "size"}}), nil
		}
		if calls == 2 {
			ports.page.Generation++
			ports.page.Source = "schema-change"
			// Change an unselected field that was nevertheless part of the
			// compact schema shown to the model. The chosen numeric field remains
			// valid after the required fresh planning pass.
			ports.page.Fields[0].Types = map[string]int64{"boolean": 1}
		}
		var envelope struct {
			QueryMetadata *QuestionContext `json:"query_metadata"`
		}
		if json.Unmarshal(body, &envelope) != nil {
			t.Fatal("invalid query metadata")
		}
		collection, field := "", ""
		if envelope.QueryMetadata != nil && envelope.QueryMetadata.PlanHandles != nil {
			for _, handle := range envelope.QueryMetadata.PlanHandles.Collections {
				if handle.ID == "things" {
					collection = handle.Handle
				}
			}
			for _, handle := range envelope.QueryMetadata.PlanHandles.Fields {
				if handle.ID == id {
					field = handle.Handle
				}
			}
		}
		if collection == "" || field == "" {
			t.Fatal("fresh query handles missing")
		}
		plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: collection, Output: collection, Mode: "count"}
		raw, _ := json.Marshal(plan)
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
	}))
	s.catalog = ports
	s.options.UsePlanHandles = true
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		return schemacatalog.NavigationPage{Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: ports.page.Generation, Score: 1, Matches: []schemacatalog.NavigationMatch{{Kind: "collection", Text: "things"}}}}, Coverage: "published_schemas_only", SemanticCoverage: "unavailable"}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: ports.page.Generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || calls != 4 || base.executions != 1 || out.Attempts != 4 {
		t.Fatalf("fresh planning pass failed: code=%d calls=%d executions=%d body=%s", w.Code, calls, base.executions, w.Body.String())
	}
}

func TestDiscoveryRelationDriftPreservesAutomaticProvenance(t *testing.T) {
	definition := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: 7}, Right: schemacatalog.RelationEndpoint{Collection: "users", Generation: 7}, Pairs: []schemacatalog.RelationPair{{Left: "owner", Right: "id", Type: "string"}}}
	refreshed := definition
	refreshed.Left.Generation, refreshed.Right.Generation = 8, 8
	inference := &schemacatalog.InferredSupport{PolicyDigest: strings.Repeat("a", 64)}
	for _, tc := range []struct {
		name     string
		observed QuestionRelation
		current  schemacatalog.DeclaredRelation
		err      error
		want     error
	}{
		{"compatible inferred refresh", QuestionRelation{ID: "edge", Revision: 2, Origin: schemacatalog.AutomaticInferredState, Definition: definition, Inference: inference}, schemacatalog.DeclaredRelation{ID: "edge", Revision: 3, State: schemacatalog.AutomaticInferredState, Definition: refreshed, Inference: inference}, nil, nil},
		{"unchanged inferred", QuestionRelation{Revision: 2, Origin: schemacatalog.AutomaticInferredState}, schemacatalog.DeclaredRelation{Revision: 2, State: schemacatalog.AutomaticInferredState}, nil, nil},
		{"moved inferred", QuestionRelation{Revision: 2, Origin: schemacatalog.AutomaticInferredState}, schemacatalog.DeclaredRelation{Revision: 3, State: schemacatalog.AutomaticInferredState}, nil, errQuestionSchemaChanged},
		{"missing inferred", QuestionRelation{Revision: 2, Origin: schemacatalog.AutomaticInferredState}, schemacatalog.DeclaredRelation{}, ErrMissing, errQuestionSchemaChanged},
		{"moved manual", QuestionRelation{Revision: 2}, schemacatalog.DeclaredRelation{Revision: 3, State: "approved"}, nil, ErrConflict},
		{"missing manual", QuestionRelation{Revision: 2}, schemacatalog.DeclaredRelation{}, ErrMissing, ErrMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := discoveryRelationDrift(tc.observed, tc.current, tc.err)
			if !errors.Is(err, tc.want) || tc.want == nil && err != nil {
				t.Fatalf("got %v want %v", err, tc.want)
			}
		})
	}
}

func TestDiscoveryRejectsChangedSelectionEvidence(t *testing.T) {
	for _, mode := range []string{"new-candidate", "removed-candidate", "cursor", "empty-now-matches", "field-type", "handoff-candidate", "post-execution-candidate"} {
		t.Run(mode, func(t *testing.T) {
			base, _ := questionFixture(t)
			ports := &movingQuestionPorts{questionPorts: base}
			calls, changed := 0, false
			s := questionServer(t, base, proposalFunc(func(_ context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, FieldText: "size"}}), nil
				}
				if mode == "handoff-candidate" && calls == 2 {
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				}
				changed = mode != "post-execution-candidate"
				if mode == "field-type" {
					ports.page.Generation++
					ports.page.Source = "changed"
					// Even an unreferenced candidate field influenced selection.
					ports.page.Fields[0].Types = map[string]int64{"boolean": 1}
				}
				if mode == "empty-now-matches" {
					return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "insufficient_context", Clarification: "missing"}), nil
				}
				plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}
				if mode == "handoff-candidate" {
					return queryProposal(plan), nil
				}
				raw, _ := json.Marshal(plan)
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
			}))
			s.catalog = ports
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: ports.page.Generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if mode == "empty-now-matches" && !changed {
					page.Collections = nil
				}
				if changed {
					switch mode {
					case "new-candidate", "handoff-candidate", "post-execution-candidate":
						page.Collections = append(page.Collections, schemacatalog.CollectionEntry{Collection: "things2", Generation: 1})
					case "removed-candidate":
						page.Collections = nil
					case "cursor":
						page.NextCollection = "things"
					}
				}
				return page, nil
			})
			if mode == "post-execution-candidate" {
				s.executor = discoveryAfterExecutor{Executor: base, after: func() { changed = true }}
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			wantCalls, wantExec := 2, 0
			if mode == "handoff-candidate" {
				wantCalls = 3
			}
			if mode == "post-execution-candidate" {
				wantExec = 1
			}
			if w.Code != 409 || calls != wantCalls || base.executions != wantExec {
				t.Fatal("changed discovery evidence escaped", w.Code, w.Body.String(), calls, base.executions)
			}
		})
	}
}

func TestDiscoveryEvidenceAtomicityAndCancellation(t *testing.T) {
	base, _ := questionFixture(t)
	s := questionServer(t, base, nil)
	known := map[string]int64{"a": 7, "b": 7}
	before := maps.Clone(known)
	searches := []DiscoverySearch{}
	for _, id := range []string{"a", "b"} {
		searches = append(searches, DiscoverySearch{Request: schemacatalog.CollectionSearch{ExactCollection: id, Limit: 1}, Page: schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: id, Generation: 7}}}})
	}
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		if q.ExactCollection == "b" {
			return schemacatalog.CollectionPage{}, nil
		}
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "a", Generation: 8}}}, nil
	})
	if err := s.refreshDiscoveryEvidence(context.Background(), "tenant", searches, nil, known, nil, nil); !errors.Is(err, ErrConflict) || !maps.Equal(known, before) {
		t.Fatal("failed evidence partially advanced known generations", err, known)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.refreshDiscoveryEvidence(ctx, "tenant", nil, nil, known, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type changingDiscoveryRelations struct {
	discoveryMeaning
	added bool
}

func (m *changingDiscoveryRelations) Relations(ctx context.Context, tenant string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	if !m.added {
		return schemacatalog.RelationPage{Relations: []schemacatalog.DeclaredRelation{}}, nil
	}
	return m.discoveryMeaning.Relations(ctx, tenant, q)
}

func TestDiscoveryInspectionRetainsEdgesAndRechecksMissingNeighbors(t *testing.T) {
	for _, mode := range []string{"missing-neighbor", "new-mapping"} {
		t.Run(mode, func(t *testing.T) {
			base, _ := questionFixture(t)
			s := questionServer(t, base, nil)
			m := &changingDiscoveryRelations{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}, added: mode == "missing-neighbor"}
			s.options.Meaning = m
			published := false
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if q.ExactCollection != "related" {
					t.Fatal(q)
				}
				page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
				if published {
					page.Collections = []schemacatalog.CollectionEntry{{Collection: "related", Generation: 7}}
				}
				return page, nil
			})
			known := map[string]int64{"things": 7}
			prior, err := s.readDiscoveryInspection(context.Background(), "tenant", "things", known)
			if err != nil {
				t.Fatal(err)
			}
			published, m.added = true, true
			err = s.refreshDiscoveryEvidence(context.Background(), "tenant", nil, []discoveryInspection{prior}, known, nil, nil)
			if mode == "missing-neighbor" && !errors.Is(err, ErrConflict) || mode == "new-mapping" && err != nil || len(known) != 1 {
				t.Fatal("observed edge dependencies changed or new mappings contaminated view", err, known)
			}
		})
	}
}

func TestDiscoveryCandidateMappingsRetainObservedView(t *testing.T) {
	base, _ := questionFixture(t)
	s := questionServer(t, base, nil)
	m := &changingDiscoveryRelations{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}}
	s.options.Meaning = m
	p := &preparedQuestion{metadata: QuestionContext{Collections: []QuestionCollection{{Collection: "things"}, {Collection: "related"}}}, scopes: map[string]QuestionScope{"things": {}, "related": {}}, relations: map[string]QuestionRelation{}}
	if err := s.checkDiscoveryCandidateRelations(context.Background(), "tenant", p); err != nil {
		t.Fatal(err)
	}
	m.added = true
	if err := s.checkDiscoveryCandidateRelations(context.Background(), "tenant", p); err != nil {
		t.Fatal("background mapping addition invalidated observed view", err)
	}
}

type discoveryUnusedCandidateCatalog struct {
	Catalog
	change string
}

func (c discoveryUnusedCandidateCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	g, err := c.Catalog.Schema(ctx, col, after)
	if col.CollectionID == "unused" {
		g.Generation, g.Source = 8, "new-unused-data"
	}
	return g, err
}

func (c discoveryUnusedCandidateCatalog) Fields(ctx context.Context, col jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	page, err := c.Catalog.Fields(ctx, col, q)
	if col.CollectionID == "unused" {
		page.Generation, page.Source = 8, "new-unused-data"
		page.Fields = slices.Clone(page.Fields)
		switch c.change {
		case "type":
			page.Fields[0].Types = map[string]int64{"boolean": 1}
		case "add":
			page.Fields = append(page.Fields, jsonprofile.Field{ID: strings.Repeat("f", 64), Path: `$["zzUnrelated"]`, Types: map[string]int64{"string": 1}})
		case "remove":
			page.Fields = page.Fields[1:]
		}
	}
	return page, err
}

func TestDiscoveryUnusedCandidateMustRemainCompatible(t *testing.T) {
	for _, change := range []string{"none", "add", "type", "remove"} {
		t.Run(change, func(t *testing.T) {
			base, _ := questionFixture(t)
			s := questionServer(t, base, nil)
			s.catalog = discoveryUnusedCandidateCatalog{Catalog: base, change: change}
			known := map[string]int64{"things": 7, "unused": 7}
			observed := map[string]Schema{}
			fields := map[string]QuestionCollection{}
			for id := range known {
				observed[id] = Schema{State: "ready", Complete: true, Generation: 7, Source: base.page.Source}
				fields[id] = QuestionCollection{Collection: id, Fields: newQuestionFieldEvidence(QuestionFieldLookup{}, base.page, QuestionContext{}).fields}
			}
			page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}, {Collection: "unused", Generation: 7}}}
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				out := page
				out.Collections = slices.Clone(page.Collections)
				out.Collections[1].Generation = 8
				return out, nil
			})
			err := s.refreshDiscoveryEvidence(context.Background(), "tenant", []DiscoverySearch{{Request: schemacatalog.CollectionSearch{Limit: 20}, Page: page}}, nil, known, observed, fields)
			if change == "type" || change == "remove" {
				if !errors.Is(err, errQuestionSchemaChanged) || known["unused"] != 7 || observed["unused"].Generation != 7 {
					t.Fatal("unused candidate drift escaped or partially committed", err, known)
				}
			} else if err != nil || known["unused"] != 8 || observed["unused"].Generation != 8 {
				t.Fatal("compatible unused candidate write rejected", err, known)
			}
		})
	}
}
