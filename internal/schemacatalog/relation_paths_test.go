package schemacatalog

import (
	"context"
	"fmt"
	"sort"
	"testing"
)

func approvedEdge(id, left, right string) DeclaredRelation {
	return DeclaredRelation{
		ID: id, Revision: 1, State: "approved", Actor: "user",
		Definition: RelationDefinition{
			Left:  RelationEndpoint{Collection: left, Generation: 1},
			Right: RelationEndpoint{Collection: right, Generation: 1},
			Pairs: []RelationPair{{Left: "left-field", Right: "right-field", Type: "string"}},
		},
		Bindings: []RelationBinding{{
			Left:  Reference{Path: []string{"left"}, Type: "string"},
			Right: Reference{Path: []string{"right"}, Type: "string"},
		}},
	}
}

func TestFindApprovedRelationPathsPagesPastHighDegreeDistractors(t *testing.T) {
	relations := []DeclaredRelation{}
	for i := 0; i < 40; i++ {
		relations = append(relations, approvedEdge(fmt.Sprintf("edge-%03d", i), "devices", fmt.Sprintf("device_archive_%03d", i)))
	}
	relations = append(relations,
		approvedEdge("edge-900", "devices", "installations"),
		approvedEdge("edge-901", "installations", "software"),
	)
	read := func(_ context.Context, tenant string, search RelationSearch) (RelationPage, error) {
		if tenant != "tenant" || search.State != "approved" {
			t.Fatal(tenant, search)
		}
		var matches []DeclaredRelation
		for _, relation := range relations {
			if (relation.Definition.Left.Collection == search.Collection || relation.Definition.Right.Collection == search.Collection) && relation.ID > search.AfterID {
				matches = append(matches, relation)
			}
		}
		sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
		page := RelationPage{ExecutionPolicy: RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
		if len(matches) > search.Limit {
			page.Relations = matches[:search.Limit]
			page.NextID = page.Relations[len(page.Relations)-1].ID
		} else {
			page.Relations = matches
		}
		return page, nil
	}
	result, err := FindApprovedRelationPaths(context.Background(), "tenant", "devices", "software", 8, read)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Exhaustive || len(result.Paths) != 1 || result.EdgesRead < 42 {
		t.Fatalf("result=%+v", result)
	}
	path := result.Paths[0]
	if fmt.Sprint(path.Collections) != "[devices installations software]" || path.Relations[0].ID != "edge-900" || path.Relations[1].ID != "edge-901" {
		t.Fatalf("path=%+v", path)
	}
}

func TestFindApprovedRelationPathsIsBounded(t *testing.T) {
	starts := map[string]int{}
	read := func(_ context.Context, _ string, search RelationSearch) (RelationPage, error) {
		page := RelationPage{ExecutionPolicy: RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
		start := starts[search.Collection]
		for i := 0; i < RelationPathPageSize; i++ {
			id := fmt.Sprintf("edge-%s-%05d", search.Collection, start+i)
			page.Relations = append(page.Relations, approvedEdge(id, search.Collection, fmt.Sprintf("neighbor_%05d", start+i)))
		}
		starts[search.Collection] += RelationPathPageSize
		page.NextID = page.Relations[len(page.Relations)-1].ID
		return page, nil
	}
	result, err := FindApprovedRelationPaths(context.Background(), "tenant", "devices", "software", 8, read)
	if err != nil {
		t.Fatal(err)
	}
	if result.Exhaustive || result.EdgesRead != RelationPathMaxEdges {
		t.Fatalf("result=%+v", result)
	}
}
