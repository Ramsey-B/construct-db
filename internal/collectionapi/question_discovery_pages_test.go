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

type inspectionPageMeaning struct{ dispatchMeaning }

func (m *inspectionPageMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	var page schemacatalog.RelationPage
	for _, edge := range m.edges {
		if edge.Definition.Left.Collection == q.Collection {
			page.Relations = append(page.Relations, edge)
		}
	}
	return page, nil
}

func denseInspectionEdges() []schemacatalog.DeclaredRelation {
	var edges []schemacatalog.DeclaredRelation
	for _, col := range []string{"c41", "c17"} {
		for i := 0; i < 8; i++ {
			r := pathRelation()
			r.ID = fmt.Sprintf("%s-edge-%d", col, i)
			r.Definition.Left.Collection = col
			r.Definition.Right.Collection = fmt.Sprintf("neighbor%d", i)
			r.State = schemacatalog.AutomaticInferredState
			r.Inference = &schemacatalog.InferredSupport{
				Policy: "diagnostic", PolicyDigest: strings.Repeat("a", 64), Version: schemacatalog.FrequencyInferredRelationshipVersion,
				Score: 0.8, MinimumScore: 0.5, Meaning: "statistical_association_not_identity_guarantee",
				Features:    schemacatalog.InferredFeatures{Version: schemacatalog.InferredRelationshipVersion, MatchedKeys: 9007199254740993, KeyType: "string"},
				Measurement: schemacatalog.RelationshipMeasurement{LeftSource: strings.Repeat("b", 64), RightSource: strings.Repeat("c", 64)},
			}
			edges = append(edges, r)
		}
	}
	return edges
}

func TestDiscoveryFirstDensePageFollowsQuestionWithoutSelectingSource(t *testing.T) {
	meta := discoveryContext{Question: "Which employees are assigned?", pageInspections: true}
	inspection := discoveryInspection{Collection: "opaque"}
	known := map[string]int64{"opaque": 7}
	for i := 0; i < 20; i++ {
		col := fmt.Sprintf("other%d", i)
		known[col] = 7
		meta.Candidates = append(meta.Candidates, schemacatalog.CollectionCard{Collection: col, Generation: 7})
	}
	for i := 0; i < 8; i++ {
		r := pathRelation()
		r.ID = fmt.Sprintf("edge%d", i)
		r.Definition.Left.Collection = "opaque"
		r.Definition.Right.Collection = fmt.Sprintf("other%d", i)
		term := "invoice"
		if i >= 4 {
			term = "employee"
		}
		r.Bindings = []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{term}, ArrayPaths: [][]string{{"assignments"}}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"key"}, Type: "string"}}}
		r.State = schemacatalog.AutomaticInferredState
		r.Inference = &schemacatalog.InferredSupport{Score: 0.8}
		if i < 4 {
			r.Inference.Score = 0.99
		} // greater overlap is not business relevance
		inspection.Relations = append(inspection.Relations, questionRelation(r))
	}
	meta.Inspections = []discoveryInspection{inspection}
	before, _ := json.Marshal(meta)
	view := discoveryInspectionView(meta)
	if view.ActiveInspectionPage != "i0:p1" || len(view.InspectionPages) != 2 || len(view.Inspections) != 1 || view.Inspections[0].Relations[0].ID != "edge4" || !reflect.DeepEqual(view.Candidates, meta.Candidates) {
		t.Fatal("question-directed first-page staging failed", view.ActiveInspectionPage)
	}
	for i, page := range view.InspectionPages {
		for j, edge := range page.Edges {
			original := inspection.Relations[i*4+j]
			if !reflect.DeepEqual(edge.Bindings, original.Bindings) || edge.Score == nil || *edge.Score != original.Inference.Score {
				t.Fatal("directory hid key semantics or weights")
			}
		}
	}
	focus, used := discoveryWorkingSetFocus(known, meta, 8)
	if !used || len(focus) != 5 || focus["opaque"] != 7 || focus["other4"] != 7 || focus["other7"] != 7 || focus["other0"] != 0 || len(known) != 21 {
		t.Fatal("incorrect staging scope", focus)
	}
	after, _ := json.Marshal(meta)
	if string(before) != string(after) {
		t.Fatal("staging mutated authoritative evidence")
	}
	meta.Question = "Which invoices are assigned?"
	if discoveryInspectionView(meta).ActiveInspectionPage != "i0:p0" {
		t.Fatal("page selection ignored changed question")
	}
	meta.inspectionPage = "i0:p1"
	if discoveryInspectionView(meta).ActiveInspectionPage != "i0:p1" {
		t.Fatal("explicit page request overruled")
	}
}

// Replays the failed c41 -> c17 transition with dense measured edges, without a
// model or bucket reads. This is an API navigation regression, not live accuracy.
func TestDiscoveryDenseInspectionTransitionAndRevisit(t *testing.T) {
	for _, mode := range []string{"revisit", "offscreen_change", "forged_page"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &inspectionPageMeaning{dispatchMeaning{questionMeaning: questionMeaning{revision: 1}, edges: denseInspectionEdges()}}
			var cards []schemacatalog.CollectionCard
			for i := 0; i < 20; i++ {
				card := schemacatalog.CollectionCard{Collection: fmt.Sprintf("competitor%d", i), Generation: 7}
				for j := 0; j < 4; j++ {
					card.Matches = append(card.Matches, schemacatalog.NavigationMatch{Kind: "field", Text: "observed", FieldID: fmt.Sprintf("%064d", i*4+j), Path: `$["observedInstalls"][]`})
				}
				cards = append(cards, card)
			}
			cards[0].Collection, cards[1].Collection = "c41", "c17"
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				grammar, _ := json.Marshal(schema)
				if len(body)+len(grammar)+len(instructions) > discoveryContextBytes {
					t.Fatal("oversized dispatch")
				}
				t.Logf("decision=%d input_bytes=%d", calls, len(body)+len(grammar)+len(instructions))
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "c41"}), nil
				}
				var view discoveryContext
				if err := json.Unmarshal(expandCandidateMatches(t, body), &view); err != nil {
					t.Fatal(err)
				}
				if calls == 2 {
					if len(view.InspectionPages) != 2 || len(view.Inspections) != 1 || view.Inspections[0].Collection != "c41" {
						t.Fatal("dense first explicit inspection was not paged", len(view.InspectionPages), len(view.Inspections))
					}
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "c17"}), nil
				}
				if len(view.InspectionPages) != 4 || len(view.Inspections) != 1 || !reflect.DeepEqual(view.Candidates, cards) {
					t.Fatal("lost directory/candidates or accumulated full inspections", len(view.InspectionPages), len(view.Inspections))
				}
				if calls == 3 {
					if view.ActiveInspectionPage != "i1:p0" || view.Inspections[0].Collection != "c17" {
						t.Fatal("latest inspection not active")
					}
					if mode == "offscreen_change" {
						m.edges[0].Revision++
						// Replace the slice rather than mutating its shared backing
						// array. questionRelation intentionally copies these immutable
						// definitions by value, as the persisted catalog does.
						m.edges[0].Definition.Pairs = []schemacatalog.RelationPair{{Left: "changed-field", Right: "right-field", Type: "string"}}
					}
					page := "i0:p1"
					if mode == "forged_page" {
						page = "i400:p1"
					}
					return discoveryProposal(discoveryDecision{Action: "inspection_page", Page: page}), nil
				}
				if calls != 4 || view.ActiveInspectionPage != "i0:p1" || view.Inspections[0].Collection != "c41" || len(view.Inspections[0].Relations) != 4 || view.Inspections[0].Relations[0].ID != "c41-edge-4" {
					t.Fatal("could not restore earlier edge page", calls, view.ActiveInspectionPage)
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
			if p.executions != 0 {
				t.Fatal("navigation executed a query")
			}
			switch mode {
			case "revisit":
				if w.Code != 200 || calls != 4 || !strings.Contains(w.Body.String(), `"reason":"ambiguous_request"`) {
					t.Fatal(w.Code, calls, w.Body.String())
				}
			case "offscreen_change":
				if w.Code != 409 || calls != 3 {
					t.Fatal("evicted evidence no longer fenced", w.Code, calls, w.Body.String())
				}
			case "forged_page":
				if w.Code != 200 || calls != 3 || !strings.Contains(w.Body.String(), `"reason":"invalid_proposal"`) {
					t.Fatal("unissued page accepted", w.Code, calls, w.Body.String())
				}
			}
		})
	}
}

func TestDiscoveryInspectionPagesPreserveCompleteEvidence(t *testing.T) {
	meta := discoveryContext{pageInspections: true, Candidates: []schemacatalog.CollectionCard{{Collection: "other", Generation: 9}}}
	for _, col := range []string{"c41", "c17"} {
		inspection := discoveryInspection{Collection: col, MoreRelations: true}
		for _, edge := range denseInspectionEdges() {
			if edge.Definition.Left.Collection == col {
				inspection.Relations = append(inspection.Relations, questionRelation(edge))
			}
		}
		for i := 0; i < 12; i++ {
			inspection.Descriptions = append(inspection.Descriptions, QuestionDescription{ID: fmt.Sprint(col, i), Revision: 2, Text: "User-provided scoped meaning"})
		}
		meta.Inspections = append(meta.Inspections, inspection)
	}
	before, _ := json.Marshal(meta)
	view := discoveryInspectionView(meta)
	seenEdges, seenNotes := map[string]bool{}, map[string]bool{}
	for _, entry := range view.InspectionPages {
		meta.inspectionPage = entry.Page
		page := discoveryInspectionView(meta)
		if len(page.Inspections) != 1 || !page.Inspections[0].MoreRelations || !reflect.DeepEqual(page.Candidates, meta.Candidates) {
			t.Fatal("source incompleteness or candidates lost")
		}
		for _, edge := range page.Inspections[0].Relations {
			seenEdges[edge.ID] = true
		}
		for _, note := range page.Inspections[0].Descriptions {
			seenNotes[note.ID] = true
		}
	}
	after, _ := json.Marshal(meta)
	if string(before) != string(after) || len(seenEdges) != 16 || len(seenNotes) != 24 {
		t.Fatal("retained evidence mutated or unreachable", len(seenEdges), len(seenNotes))
	}
}

func TestDiscoveryInspectionPagesDoNotHideConflictingMeaning(t *testing.T) {
	meta := discoveryContext{pageInspections: true, inspectionPage: "i1:p0", Inspections: []discoveryInspection{
		{Collection: "a", Descriptions: []QuestionDescription{{ID: "shared", Revision: 1, Text: "First meaning"}}},
		{Collection: "b", Descriptions: []QuestionDescription{{ID: "shared", Revision: 1, Text: "Conflicting meaning"}}},
	}}
	view := discoveryInspectionView(meta)
	if len(view.InspectionPages) != 0 || !reflect.DeepEqual(meta.Inspections, view.Inspections) {
		t.Fatal("conflict hidden behind a page")
	}
}
