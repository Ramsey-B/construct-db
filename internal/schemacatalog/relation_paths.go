package schemacatalog

import (
	"context"
	"sort"

	"jsonstorage/internal/jsonprofile"
)

const (
	RelationPathPageSize = 32
	RelationPathMaxEdges = 256
	RelationPathMaxPaths = 8
)

type RelationPageReaderFunc func(context.Context, string, RelationSearch) (RelationPage, error)

type RelationPath struct {
	Collections []string           `json:"collections"`
	Relations   []DeclaredRelation `json:"relations"`
}

type RelationPathResult struct {
	Paths      []RelationPath `json:"paths"`
	Exhaustive bool           `json:"exhaustive"`
	EdgesRead  int            `json:"edges_read"`
}

// FindApprovedRelationPaths performs bounded metadata graph traversal. Every
// returned edge is still revision-checked by query binding and execution.
func FindApprovedRelationPaths(ctx context.Context, tenant, from, to string, maxCollections int, read RelationPageReaderFunc) (RelationPathResult, error) {
	var out RelationPathResult
	if read == nil || from == to || maxCollections < 2 || maxCollections > 16 ||
		(jsonprofile.Collection{TenantID: tenant, CollectionID: from}).Validate() != nil ||
		(jsonprofile.Collection{TenantID: tenant, CollectionID: to}).Validate() != nil {
		return out, ErrSearch
	}
	type frontier struct {
		collections []string
		relations   []DeclaredRelation
		seen        map[string]bool
	}
	queue := []frontier{{collections: []string{from}, seen: map[string]bool{from: true}}}
	adjacency := map[string][]DeclaredRelation{}
	loaded := map[string]bool{}
	truncated := false
	load := func(collection string) error {
		if loaded[collection] {
			return nil
		}
		loaded[collection] = true
		after := ""
		for {
			page, err := read(ctx, tenant, RelationSearch{Collection: collection, State: "approved", AfterID: after, Limit: RelationPathPageSize})
			if err != nil {
				return err
			}
			if page.ExecutionPolicy != RelationshipExecutionPolicy || page.Freshness != "revalidate_at_execution" || len(page.Relations) > RelationPathPageSize {
				return ErrNotReady
			}
			last := after
			for _, relation := range page.Relations {
				if out.EdgesRead == RelationPathMaxEdges {
					out.Exhaustive = false
					truncated = true
					return nil
				}
				if !ExecutableRelationState(relation.State) || relation.Revision < 1 || relation.ID <= last || relation.ValidateRetrieved(tenant) != nil {
					return ErrNotReady
				}
				if relation.Definition.Left.Collection != collection && relation.Definition.Right.Collection != collection {
					return ErrNotReady
				}
				last = relation.ID
				out.EdgesRead++
				adjacency[collection] = append(adjacency[collection], relation)
			}
			if page.NextID == "" {
				break
			}
			if len(page.Relations) != RelationPathPageSize || page.NextID != last {
				return ErrNotReady
			}
			after = page.NextID
		}
		return nil
	}
	shortest := 0
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		current := queue[0]
		queue = queue[1:]
		if shortest > 0 && len(current.collections) > shortest {
			continue
		}
		at := current.collections[len(current.collections)-1]
		if err := load(at); err != nil {
			return out, err
		}
		if truncated {
			return out, nil
		}
		for _, relation := range adjacency[at] {
			next := relation.Definition.Right.Collection
			if next == at {
				next = relation.Definition.Left.Collection
			}
			if current.seen[next] {
				continue
			}
			collections := append(append([]string(nil), current.collections...), next)
			relations := append(append([]DeclaredRelation(nil), current.relations...), relation)
			if next == to {
				shortest = len(collections)
				out.Paths = append(out.Paths, RelationPath{Collections: collections, Relations: relations})
				if len(out.Paths) == RelationPathMaxPaths {
					out.Exhaustive = false
					return out, nil
				}
				continue
			}
			if len(collections) >= maxCollections {
				continue
			}
			seen := make(map[string]bool, len(current.seen)+1)
			for collection := range current.seen {
				seen[collection] = true
			}
			seen[next] = true
			queue = append(queue, frontier{collections: collections, relations: relations, seen: seen})
		}
	}
	out.Exhaustive = true
	sort.Slice(out.Paths, func(i, j int) bool {
		for k := range out.Paths[i].Relations {
			if out.Paths[i].Relations[k].ID != out.Paths[j].Relations[k].ID {
				return out.Paths[i].Relations[k].ID < out.Paths[j].Relations[k].ID
			}
		}
		return false
	})
	return out, nil
}
