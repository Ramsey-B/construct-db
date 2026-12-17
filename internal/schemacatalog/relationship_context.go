package schemacatalog

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

// RelationshipContextKey nominates a pair for measurement, never establishes
// equality, meaning or authority. Names are not used to normalize stored values.
// This initial lane matches specific literal leaf names, not generic id/name.
func RelationshipContextKey(f jsonprofile.Field) string {
	kind := ""
	for typ, n := range f.Types {
		if n == 0 || typ == "null" {
			continue
		}
		if kind != "" {
			return ""
		}
		kind = typ
	}
	if kind == "number" && f.ExactInt64() {
		kind = "integer"
	}
	if kind != "string" && kind != "integer" {
		return ""
	}
	r, err := ParseProfilePath(f.Path)
	if err != nil {
		return ""
	}
	path := r.Path
	if len(path) == 0 && len(r.ArrayPaths) > 0 {
		path = r.ArrayPaths[len(r.ArrayPaths)-1]
	}
	if len(path) == 0 {
		return ""
	}
	leaf := strings.ToLower(path[len(path)-1])
	switch leaf {
	case "", "id", "key", "value", "name", "status", "state", "type":
		return ""
	}
	if len(leaf) < 3 {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(kind+"\x00"+leaf)))
}

type RelationshipContextCursor struct {
	Catalog int64  `json:"catalog"`
	Field   string `json:"field"`
}
type RelationshipContextSearch struct {
	Generation int64
	Limit      int
	After      *RelationshipContextCursor
}
type RelationshipContextPage struct {
	Candidates []RelationshipCandidate    `json:"candidates"`
	Next       *RelationshipContextCursor `json:"next,omitempty"`
	Coverage   string                     `json:"coverage"`
}

// RelationshipContextReader is a metadata-only nomination port independent of
// sampled value overlap. Its cursor pages current published metadata, not a
// frozen global catalog; later publications trigger their own discovery jobs.
type RelationshipContextReader interface {
	ContextRelationships(context.Context, jsonprofile.Collection, string, RelationshipContextSearch) (RelationshipContextPage, error)
}
