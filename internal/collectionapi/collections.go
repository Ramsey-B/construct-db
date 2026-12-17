package collectionapi

import (
	"net/http"
	"slices"

	"jsonstorage/internal/schemacatalog"
)

func sameCollectionTags(a, b []string) bool {
	left, le := schemacatalog.NormalizeCollectionTags(a)
	right, re := schemacatalog.NormalizeCollectionTags(b)
	return le == nil && re == nil && slices.Equal(left, right)
}

func (s *Server) collections(w http.ResponseWriter, r *http.Request) {
	tenant, err := s.tenant(r)
	if err != nil {
		send(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.URL.RawQuery != "" {
		fail(w, ErrInvalid)
		return
	}
	var in schemacatalog.CollectionSearch
	if !decode(w, r, &in) {
		return
	}
	if in.Validate(tenant) != nil {
		fail(w, ErrInvalid)
		return
	}
	if s.options.Collections == nil {
		fail(w, ErrUnsupported)
		return
	}
	out, err := s.options.Collections.Collections(r.Context(), tenant, in)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, http.StatusOK, out)
}
