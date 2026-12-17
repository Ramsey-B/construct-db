package collectionapi

import (
	"jsonstorage/internal/schemacatalog"
	"net/http"
)

func (s *Server) relationships(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in schemacatalog.RelationshipSearch
	if !decode(w, r, &in) {
		return
	}
	field := r.PathValue("field")
	if in.Generation < 1 || in.Limit < 1 || in.Limit > 32 || schemacatalog.ValidateLookup(in.Generation, []string{field}) != nil {
		fail(w, ErrInvalid)
		return
	}
	if s.options.Relationships == nil {
		fail(w, ErrUnsupported)
		return
	}
	out, err := s.options.Relationships.Relationships(r.Context(), c, field, in)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, 200, out)
}
