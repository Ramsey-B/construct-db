package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

type dispatchMeaning struct {
	questionMeaning
	edges []schemacatalog.DeclaredRelation
}

func (m *dispatchMeaning) Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	return schemacatalog.RelationPage{Relations: m.edges}, nil
}
func (m *dispatchMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	for _, r := range m.edges {
		if r.ID == id {
			return r, nil
		}
	}
	return schemacatalog.DeclaredRelation{}, ErrMissing
}

func TestDiscoveryExplicitInspectionKeepsPagedAlternatives(t *testing.T) {
	for _, mutate := range []bool{false, true} {
		t.Run(fmt.Sprint("mutate=", mutate), func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &dispatchMeaning{questionMeaning: questionMeaning{revision: 1}}
			for i := 0; i < 8; i++ {
				r := pathRelation()
				r.ID = fmt.Sprintf("edge-%d", i)
				r.State = schemacatalog.AutomaticInferredState
				r.Definition.Right.Collection = fmt.Sprintf("neighbor%d", i)
				r.Inference = &schemacatalog.InferredSupport{
					Policy: "diagnostic", PolicyDigest: strings.Repeat("a", 64),
					Version: schemacatalog.FrequencyInferredRelationshipVersion, Score: 0.8,
					MinimumScore: 0.5, Meaning: "statistical_association_not_identity_guarantee",
					Features:    schemacatalog.InferredFeatures{Version: schemacatalog.InferredRelationshipVersion, MatchedKeys: 9007199254740993, KeyType: "string"},
					Measurement: schemacatalog.RelationshipMeasurement{LeftSource: strings.Repeat("b", 64), RightSource: strings.Repeat("c", 64)},
				}
				m.edges = append(m.edges, r)
			}
			var cards []schemacatalog.CollectionCard
			for i := 0; i < 20; i++ {
				card := schemacatalog.CollectionCard{Collection: fmt.Sprintf("competitor%d", i), Generation: 7}
				if i == 0 {
					card.Collection = "things"
				}
				for j := 0; j < 4; j++ {
					card.Matches = append(card.Matches, schemacatalog.NavigationMatch{Kind: "field", Text: "material", FieldID: fmt.Sprintf("%064d", i*4+j), Path: `$["certifiedMaterials"][]`})
				}
				cards = append(cards, card)
			}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				encoded, _ := json.Marshal(schema)
				if len(body)+len(instructions)+len(encoded) > discoveryContextBytes {
					t.Fatal("oversize model request")
				}
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "things"}), nil
				}
				var view struct {
					Candidates  []schemacatalog.CollectionCard `json:"candidates"`
					Inspections []struct {
						Relations []map[string]json.RawMessage `json:"approved_relations"`
						Refs      []discoveryMeaningRef        `json:"approved_relation_refs"`
					} `json:"inspections"`
					QueryMetadata struct {
						Relations []map[string]json.RawMessage `json:"approved_relations"`
					} `json:"query_metadata"`
					Tables []inferenceWireTable      `json:"inference_tables"`
					Pages  []discoveryInspectionPage `json:"inspection_pages"`
				}
				if err := json.Unmarshal(expandCandidateMatches(t, body), &view); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(view.Candidates, cards) || len(view.Inspections) != 1 || len(view.Inspections[0].Relations)+len(view.Inspections[0].Refs) != 4 || len(view.Tables) != 1 || len(view.Pages) != 2 || len(view.Pages[0].Edges)+len(view.Pages[1].Edges) != 8 {
					t.Fatal("missing alternatives or compact evidence", len(view.Candidates), len(view.Inspections), len(view.Tables), len(view.Inspections[0].Relations), len(view.Pages))
				}
				definitions := append(view.Inspections[0].Relations, view.QueryMetadata.Relations...)
				if len(definitions) < 4 {
					t.Fatal("missing active-page authority")
				}
				for i, r := range definitions {
					var ref inferenceWireRef
					if json.Unmarshal(r["inference_ref"], &ref) != nil || ref.Row < 0 || ref.Row >= len(view.Tables[0].Rows) || ref.Table != 0 {
						t.Fatal("missing evidence reference", i)
					}
				}
				if mutate {
					m.edges[0].Revision++
				}
				return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which source?"}), nil
			}))
			s.options.Meaning = m
			s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
				return schemacatalog.NavigationPage{Cards: cards, Coverage: "published_schemas_only", SemanticCoverage: "unavailable"}, nil
			})
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if calls != 2 || p.executions != 0 || w.Code != 200 || !strings.Contains(w.Body.String(), `"reason":"ambiguous_request"`) {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}

func TestCompactDiscoveryDispatchKeepsExistingTables(t *testing.T) {
	body := []byte(`{"question":"` + strings.Repeat("x", discoveryContextBytes) + `","inference_tables":[{"columns":["score"],"rows":[[0.8]]}],"inspections":[{"approved_relations":[{"inference_ref":{"table":0,"row":0}}]}]}`)
	out, _, _, err := compactDiscoveryDispatch(body, discoverySchema(nil, nil, nil), inferenceTableInstructions+discoveryInstructions, false)
	if err != nil || string(out) != string(body) {
		t.Fatal("existing reference targets overwritten", err)
	}
}

func TestCompactDiscoveryDispatchDoesNotTruncate(t *testing.T) {
	for _, size := range []int{1, discoveryContextBytes + 1} {
		body, _ := json.Marshal(map[string]any{"question": strings.Repeat("x", size), "candidates": []map[string]string{{"collection": "one"}, {"collection": "two"}}})
		schema := discoverySchema(map[string]int64{"one": 1, "two": 1}, nil, nil)
		beforeSchema, _ := json.Marshal(schema)
		out, _, instructions, err := compactDiscoveryDispatch(body, schema, discoveryInstructions, false)
		if err != nil || string(out) != string(body) {
			t.Fatal("wire fallback truncated uncompressible evidence", err)
		}
		afterSchema, _ := json.Marshal(schema)
		if string(beforeSchema) != string(afterSchema) {
			t.Fatal("mutated the authoritative grammar")
		}
		if size == 1 && instructions != discoveryInstructions {
			t.Fatal("in-budget dispatch unnecessarily rewritten")
		}
	}
}
