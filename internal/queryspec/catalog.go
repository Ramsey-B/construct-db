package queryspec

import (
	"jsonstorage/internal/schemacatalog"
	"slices"
)

// ValidateArrayMatches ensures a counted witness means exactly one position.
// A deeper element join would multiply positions even when the predicate
// itself references only the outer array.
func (p Plan) ValidateArrayMatches(c Catalog) error {
	if p.ArrayMatches == 0 {
		return nil
	}
	var path []string
	check := func(id string) bool {
		f, ok := c.Collections[p.Output].Fields[id]
		if !ok || len(f.Nested) > 0 {
			return false
		}
		if f.Array == nil {
			return true
		}
		if path == nil {
			path = f.Array
		}
		return slices.Equal(path, f.Array)
	}
	for _, pred := range p.Predicates {
		if pred.Side == p.Output && !check(pred.Field) {
			return ErrPlan
		}
	}
	if path == nil {
		return ErrPlan
	}
	for _, id := range p.Relations {
		r := c.Relations[id]
		for _, pair := range r.Pairs {
			if (r.Left == p.Output && pair.LeftTransform == nil && !check(pair.Left)) ||
				(r.Right == p.Output && pair.RightTransform == nil && !check(pair.Right)) {
				return ErrPlan
			}
		}
	}
	return nil
}

// Catalog contains server-authorized field and relationship bindings. A model
// supplies only Plan IDs; it cannot supply paths, transforms or physical sources.
type Catalog struct {
	Tenant      string
	Collections map[string]Collection
	Relations   map[string]Relation
}

type Collection struct {
	Fields map[string]Field
	// Referenced contracts must be checked against the entire captured source
	// when inference predates that source, not just against matching records.
	ValidateTypes bool `json:"validate_types,omitempty"`
}

type Pair struct {
	Left, Right                   string
	LeftTransform, RightTransform *schemacatalog.KeyTransform
}

type Relation struct {
	Left, Right string
	KeyMode     string
	Pairs       []Pair
}
