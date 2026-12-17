package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestGraphBudgetRejectsBeforeStorage(t *testing.T) {
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "n0", Output: "n0", Mode: "records"}
	q := collectionapi.Query{Limits: queryspec.Limits{Rows: 1, Bytes: 1}}
	for i := 0; i < 16; i++ {
		q.Collections = append(q.Collections, collectionapi.CollectionVersion{Collection: fmt.Sprintf("n%d", i), Generation: 1})
		if i > 0 {
			id := fmt.Sprintf("r%d", i)
			p.Relations = append(p.Relations, id)
			q.Relationships = append(q.Relationships, collectionapi.RelationshipVersion{ID: id, Revision: 1})
		}
	}
	for i := 0; i < 5; i++ {
		p.AnyOf = append(p.AnyOf, queryspec.FilterBranch{Predicates: []queryspec.Predicate{{Side: "n0", Field: "flag", Op: "eq", Value: []byte("true")}}})
	}
	q.Plan = p
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "n0"}
	// Nil dependencies intentionally panic if budget rejection performs I/O.
	a := &CollectionAPI{}
	if _, err := a.Execute(context.Background(), c, q); !errors.Is(err, collectionapi.ErrBudget) {
		t.Fatal(err)
	}
	if _, err := a.StartRecordPage(context.Background(), c, q); !errors.Is(err, collectionapi.ErrBudget) {
		t.Fatal(err)
	}
	if _, err := compileJoinTree(QueryCut{tenant: "t"}, QueryCatalog{Tenant: "t"}, p, QueryLimits{Rows: 1, Bytes: 1}); !errors.Is(err, ErrQueryBudget) {
		t.Fatal(err)
	}
}
