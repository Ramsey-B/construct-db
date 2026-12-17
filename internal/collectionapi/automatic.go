package collectionapi

import (
	"context"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"net/http"
)

type AutomaticQuery struct {
	Definition schemacatalog.RelationDefinition `json:"definition"`
	Plan       queryspec.Plan                   `json:"plan"`
	Limits     queryspec.Limits                 `json:"limits"`
	After      []After                          `json:"after,omitempty"`
	RightAfter []After                          `json:"right_after,omitempty"`
}
type AutomaticResult struct {
	Scope      string                 `json:"scope"`
	Policy     string                 `json:"policy"`
	Validation RelationshipValidation `json:"validation"`
	Result     Result                 `json:"result"`
}
type AutomaticExecutor interface {
	ExecuteAutomatic(context.Context, jsonprofile.Collection, AutomaticQuery) (AutomaticResult, error)
}

func (s *Server) executeAutomatic(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in AutomaticQuery
	if !decode(w, r, &in) {
		return
	}
	if in.Definition.Validate(c.TenantID) != nil || in.Definition.Left.Collection != c.CollectionID || in.Plan.Collection != c.CollectionID || in.Plan.Relation != "" || !validAfter(c, in.After) || !validAfter(c, in.RightAfter) || in.Limits.Rows < 1 || in.Limits.Rows > 1000 || in.Limits.Bytes < 1 || in.Limits.Bytes > 8<<20 {
		fail(w, ErrInvalid)
		return
	}
	if s.options.Automatic == nil {
		fail(w, ErrUnsupported)
		return
	}
	out, e := s.options.Automatic.ExecuteAutomatic(r.Context(), c, in)
	if e != nil {
		fail(w, e)
		return
	}
	send(w, 200, out)
}
