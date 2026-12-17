package collectionapi

import (
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// ValidQueryBindings rejects mixed legacy/vector bindings before repository I/O.
// The executor also checks that the vector exactly covers the trusted graph.
func ValidQueryBindings(c jsonprofile.Collection, in Query) bool {
	p := in.Plan
	if c.Validate() != nil || p.ValidateShape() != nil || p.Collection != c.CollectionID {
		return false
	}
	if p.Version == "" {
		return len(in.Collections) == 0 && len(in.Relationships) == 0 && in.Generation > 0 && validAfter(c, in.After) && validAfter(c, in.RightAfter) && ((p.Relation != "" && in.RightGeneration > 0 && in.RelationshipRevision > 0) || (p.Relation == "" && in.RightGeneration == 0 && in.RelationshipRevision == 0 && len(in.RightAfter) == 0))
	}
	if p.Version != queryspec.JoinTreeV1 || in.Generation != 0 || in.RightGeneration != 0 || in.RelationshipRevision != 0 || len(in.After) > 0 || len(in.RightAfter) > 0 || len(in.Collections) < 1 || len(in.Collections) > queryspec.MaxTreeCollections || len(in.Relationships) != len(p.Relations) {
		return false
	}
	seen := map[string]bool{}
	total := 0
	for _, v := range in.Collections {
		col := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: v.Collection}
		if col.Validate() != nil || seen[v.Collection] || v.Generation < 1 || v.Source != "" || !validAfter(col, v.After) {
			return false
		}
		seen[v.Collection] = true
		total += len(v.After)
	}
	if !seen[p.Collection] || total > 64 {
		return false
	}
	seen = map[string]bool{}
	for _, v := range in.Relationships {
		if v.Revision < 1 || seen[v.ID] {
			return false
		}
		seen[v.ID] = true
	}
	for _, id := range p.Relations {
		if !seen[id] {
			return false
		}
	}
	return true
}
