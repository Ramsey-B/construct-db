package api

import (
	"net/http"
	"strconv"

	"jsonstorage/internal/records"
)

func (s *Server) registerDescriptions() {
	for _, resource := range []struct{ path, kind string }{{"scopes", "scope"}, {"descriptions", "description"}} {
		kind := resource.kind
		path := "/v1/catalog/" + resource.path
		s.mux.HandleFunc("PUT "+path+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			var out records.CatalogMutationResult
			var err error
			if kind == "scope" {
				var in records.ScopeWrite
				if !decode(w, r, &in) {
					return
				}
				out, err = s.store.PutCatalogScope(r.Context(), r.PathValue("id"), in)
			} else {
				var in records.DescriptionWrite
				if !decode(w, r, &in) {
					return
				}
				out, err = s.store.PutDescription(r.Context(), r.PathValue("id"), in)
			}
			if err != nil {
				fail(w, err)
				return
			}
			send(w, 200, out)
		})
		s.mux.HandleFunc("DELETE "+path+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			var in records.CatalogMutation
			if !decode(w, r, &in) {
				return
			}
			out, err := s.store.DeleteCatalogMetadata(r.Context(), kind, r.PathValue("id"), in)
			if err != nil {
				fail(w, err)
				return
			}
			send(w, 200, out)
		})
		s.mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			for key, values := range q {
				if len(values) != 1 || (key != "tenant_id" && key != "limit" && key != "after" && key != "catalog_version") {
					fail(w, &records.Error{Code: "invalid_request", Message: "unknown or repeated catalog list parameter"})
					return
				}
			}
			limit := 0
			if q.Has("limit") {
				var err error
				limit, err = strconv.Atoi(q.Get("limit"))
				if err != nil {
					fail(w, &records.Error{Code: "invalid_request", Message: "limit must be an integer"})
					return
				}
			}
			out, err := s.store.ListCatalogMetadata(r.Context(), kind, records.CatalogListRequest{TenantID: q.Get("tenant_id"), Limit: limit, After: q.Get("after"), CatalogVersion: q.Get("catalog_version")})
			if err != nil {
				fail(w, err)
				return
			}
			send(w, 200, out)
		})
	}
	s.mux.HandleFunc("POST /v1/catalog/descriptions/resolve", func(w http.ResponseWriter, r *http.Request) {
		var in records.DescriptionResolveRequest
		if !decode(w, r, &in) {
			return
		}
		out, err := s.store.ResolveDescriptions(r.Context(), in)
		if err != nil {
			fail(w, err)
			return
		}
		send(w, 200, out)
	})
}
