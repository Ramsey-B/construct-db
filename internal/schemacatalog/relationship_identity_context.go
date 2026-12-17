package schemacatalog

import (
	"slices"
	"sort"
)

// Identity context is explicit host meaning, never inferred from collection tags,
// matching names, ID syntax or equal values. Unknown does not veto string edges.
type RelationshipIdentityContext struct {
	Status      string   `json:"status"`
	Source      string   `json:"source"`
	LeftScopes  []string `json:"left_scopes"`
	RightScopes []string `json:"right_scopes"`
}

func (c RelationshipIdentityContext) Valid() bool {
	if c.Source != "host_identity_scopes_v1" || len(c.LeftScopes) > 32 || len(c.RightScopes) > 32 {
		return false
	}
	for _, ids := range [][]string{c.LeftScopes, c.RightScopes} {
		for i, id := range ids {
			if !ValidMeaningID(id) || i > 0 && ids[i-1] >= id {
				return false
			}
		}
	}
	return c.Status == identityContextStatus(c.LeftScopes, c.RightScopes)
}

func identityContextStatus(left, right []string) string {
	if len(left) == 0 || len(right) == 0 {
		return "unknown"
	}
	// Multiple identity assertions for one field are ambiguous; do not choose a
	// convenient common label and silently discard the conflicting assertion.
	if len(left) != 1 || len(right) != 1 || left[0] != right[0] {
		return "conflict"
	}
	return "compatible"
}

func AssessIdentityContext(scopes []IdentityScope, tenant string, d RelationDefinition, b []RelationBinding) RelationshipIdentityContext {
	out := RelationshipIdentityContext{Status: "unknown", Source: "host_identity_scopes_v1", LeftScopes: []string{}, RightScopes: []string{}}
	if len(d.Pairs) != 1 || len(b) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
		return out
	}
	for _, scope := range scopes {
		if scope.Tenant != tenant {
			continue
		}
		for _, side := range []struct {
			col string
			ref Reference
			ids *[]string
		}{{d.Left.Collection, b[0].Left, &out.LeftScopes}, {d.Right.Collection, b[0].Right, &out.RightScopes}} {
			for _, m := range scope.Members {
				if m.Collection == side.col && m.Type == side.ref.Type && slices.Equal(m.Path, side.ref.Path) && slices.EqualFunc(m.ArrayPaths, side.ref.ArrayPaths, slices.Equal[[]string]) {
					*side.ids = append(*side.ids, scope.ID)
					break
				}
			}
		}
	}
	sort.Strings(out.LeftScopes)
	sort.Strings(out.RightScopes)
	out.Status = identityContextStatus(out.LeftScopes, out.RightScopes)
	return out
}
