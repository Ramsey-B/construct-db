package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type stableViewMeaning struct {
	questionMeaning
	edges map[string]schemacatalog.DeclaredRelation
}

func (m *stableViewMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	var matches []schemacatalog.DeclaredRelation
	for _, edge := range m.edges {
		if schemacatalog.ExecutableRelationState(edge.State) && (edge.Definition.Left.Collection == q.Collection || edge.Definition.Right.Collection == q.Collection) {
			matches = append(matches, edge)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
	page := schemacatalog.RelationPage{Relations: matches}
	if len(matches) > q.Limit {
		page.Relations = matches[:q.Limit]
		page.NextID = page.Relations[len(page.Relations)-1].ID
	}
	return page, nil
}

func (m *stableViewMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	if edge, ok := m.edges[id]; ok {
		return edge, nil
	}
	return schemacatalog.DeclaredRelation{}, ErrMissing
}

func TestDiscoveryRelationshipPageGrowthDoesNotInvalidateRequest(t *testing.T) {
	for _, mode := range []string{"add_before", "add_after", "revoked", "removed", "changed_binding", "changed_revision"} {
		t.Run(mode, func(t *testing.T) {
			ports, _ := questionFixture(t)
			meaning := &stableViewMeaning{questionMeaning: questionMeaning{revision: 1}, edges: map[string]schemacatalog.DeclaredRelation{}}
			for i := 0; i < 8; i++ {
				edge := pathRelation()
				edge.ID, edge.Definition.Right.Collection = fmt.Sprintf("edge-%d", i), fmt.Sprintf("neighbor%d", i)
				meaning.edges[edge.ID] = edge
			}
			calls := 0
			s := questionServer(t, ports, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				switch calls {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				case 2:
					var view discoveryContext
					if json.Unmarshal(body, &view) != nil || len(view.Inspections) != 1 || len(view.Inspections[0].Relations)+len(view.Inspections[0].RelationRefs) != 4 || len(view.InspectionPages) != 2 || view.InspectionPages[0].SourceMoreRelations || view.InspectionPages[1].SourceMoreRelations || len(view.InspectionPages[0].Edges)+len(view.InspectionPages[1].Edges) != 8 {
						t.Fatal("did not retain original complete eight-edge view")
					}
					edge := meaning.edges["edge-0"]
					switch mode {
					case "add_before", "add_after":
						prefix := "a"
						if mode == "add_after" {
							prefix = "z"
						}
						for i := 0; i < 3; i++ {
							extra := edge
							extra.ID, extra.Definition.Right.Collection = fmt.Sprintf("%s-new-%d", prefix, i), fmt.Sprintf("extra%d", i)
							meaning.edges[extra.ID] = extra
						}
					case "revoked":
						edge.State = "revoked"
						meaning.edges[edge.ID] = edge
					case "removed":
						delete(meaning.edges, edge.ID)
					case "changed_binding":
						edge.Definition.Description = "different meaning without revision bump"
						meaning.edges[edge.ID] = edge
					case "changed_revision":
						edge.Revision++
						meaning.edges[edge.ID] = edge
					}
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				default:
					return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
				}
			}))
			s.options.Meaning = meaning
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" {
					t.Fatal("tenant escaped")
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			if mode == "add_before" || mode == "add_after" {
				if w.Code != 200 || out.Status != "answered" || calls != 3 || ports.executions != 1 {
					t.Fatal("additive discovery invalidated stable request", w.Code, calls, w.Body.String())
				}
			} else if w.Code == 200 || calls != 2 || ports.executions != 0 {
				t.Fatal("changed authority escaped", w.Code, calls, w.Body.String())
			}
		})
	}
}
