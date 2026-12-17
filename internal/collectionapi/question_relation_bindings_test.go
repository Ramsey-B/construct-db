package collectionapi

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestQuestionRelationPreservesLiteralBindings(t *testing.T) {
	left, err := schemacatalog.ParseProfilePath(`$["owner.id[]"]`)
	if err != nil {
		t.Fatal(err)
	}
	right, err := schemacatalog.ParseProfilePath(`$["members"][]["nested"][]["subject.key"]`)
	if err != nil {
		t.Fatal(err)
	}
	left.Type, right.Type = "string", "string"
	r := schemacatalog.DeclaredRelation{ID: "edge", Revision: 2, State: "approved", Bindings: []schemacatalog.RelationBinding{{Left: left, Right: right}}}
	q := questionRelation(r)
	b, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var roundtrip QuestionRelation
	if json.Unmarshal(b, &roundtrip) != nil || !reflect.DeepEqual(roundtrip.Bindings, r.Bindings) {
		t.Fatal("literal/array binding lost", string(b))
	}
	if roundtrip.Bindings[0].Left.Path[0] != "owner.id[]" || len(roundtrip.Bindings[0].Right.ArrayPaths) != 2 {
		t.Fatal("paths flattened")
	}
	// The same server-owned metadata is returned for selected edges; no new
	// predicate ID or execution scope is created by exposing paths.
	got := selectedQuestionRelationships(Query{Relationships: []RelationshipVersion{{ID: "edge", Revision: 2}}}, map[string]QuestionRelation{"edge": q})
	if len(got) != 1 || !reflect.DeepEqual(got[0].Bindings, r.Bindings) {
		t.Fatal("selected response lost bindings")
	}
}

func TestRankedInspectionPrefetchKeepsCompetingCandidates(t *testing.T) {
	for _, mode := range []string{"", "error", "timeout", "oversized"} {
		t.Run("mode="+mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &prefetchMeaning{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}, mode: mode}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
				calls++
				var meta discoveryContext
				if json.Unmarshal(raw, &meta) != nil {
					t.Fatal("context")
				}
				if len(meta.Candidates) != 2 || meta.Candidates[0].Collection != "things" || meta.Candidates[1].Collection != "alternative" {
					t.Fatal("rank became scope", string(raw))
				}
				if mode == "" {
					if len(meta.Inspections) == 0 || meta.Inspections[0].Collection != "things" {
						t.Fatal("missing bounded prefetch")
					}
				} else if len(meta.Inspections) != 0 {
					t.Fatal("discarded prefetch leaked", string(raw))
				}
				return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Choose a source."}), nil
			}))
			s.options.Meaning = m
			s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
				return schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable", Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}, {Collection: "alternative", Generation: 7}}}, nil
			})
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked", Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || w.Code != 200 || out.Status != "abstained" || out.Reason != "ambiguous_request" || calls != 1 || p.executions != 0 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}
