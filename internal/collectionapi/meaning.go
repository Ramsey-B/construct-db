package collectionapi

import (
	"context"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"net/http"
)

// Meaning is a semantic workflow port. Callers cannot supply approval state or
// resolved field bindings. The host separately authorizes each mutation.
type Meaning interface {
	Description(context.Context, string, string) (schemacatalog.Description, error)
	PutDescription(context.Context, string, string, string, schemacatalog.DescriptionWrite) (schemacatalog.Description, error)
	DeleteDescription(context.Context, string, string, string, int64) (schemacatalog.Description, error)
	Descriptions(context.Context, string, schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error)
	Relation(context.Context, string, string) (schemacatalog.DeclaredRelation, error)
	Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error)
	PutRelation(context.Context, string, string, string, schemacatalog.RelationWrite) (schemacatalog.DeclaredRelation, error)
	TransitionRelation(context.Context, string, string, string, string, int64) (schemacatalog.DeclaredRelation, error)
}

// Nil denies mutation. Actor identity comes from authenticated host policy, not
// request prose. Grant declaration and approval separately to future model tools.
type MeaningAuthorizer func(*http.Request, string) (string, error)

func (s *Server) meaningScope(w http.ResponseWriter, r *http.Request) (string, bool) {
	tenant, e := s.tenant(r)
	if e != nil {
		send(w, 401, map[string]string{"error": "unauthorized"})
		return "", false
	}
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil || r.URL.RawQuery != "" {
		fail(w, ErrInvalid)
		return "", false
	}
	if s.options.Meaning == nil {
		fail(w, ErrUnsupported)
		return "", false
	}
	return tenant, true
}
func (s *Server) meaningActor(w http.ResponseWriter, r *http.Request, action string) (string, bool) {
	if s.options.AuthorizeMeaning != nil {
		actor, e := s.options.AuthorizeMeaning(r, action)
		if e == nil && actor != "" {
			return actor, true
		}
	}
	send(w, 403, map[string]string{"error": "metadata_forbidden"})
	return "", false
}
func (s *Server) descriptions(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.meaningScope(w, r)
	if !ok {
		return
	}
	var in schemacatalog.DescriptionSearch
	if !decode(w, r, &in) {
		return
	}
	out, e := s.options.Meaning.Descriptions(r.Context(), tenant, in)
	if e != nil {
		fail(w, e)
		return
	}
	send(w, 200, out)
}

func (s *Server) relations(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.meaningScope(w, r)
	if !ok {
		return
	}
	var in schemacatalog.RelationSearch
	if !decode(w, r, &in) {
		return
	}
	out, e := s.options.Meaning.Relations(r.Context(), tenant, in)
	if e != nil {
		fail(w, e)
		return
	}
	send(w, 200, out)
}
func (s *Server) description(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.meaningScope(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if !schemacatalog.ValidMeaningID(id) {
		fail(w, ErrInvalid)
		return
	}
	var out schemacatalog.Description
	var e error
	if r.Method == "GET" {
		if !empty(w, r) {
			return
		}
		out, e = s.options.Meaning.Description(r.Context(), tenant, id)
	} else {
		actor, ok := s.meaningActor(w, r, "description.write")
		if !ok {
			return
		}
		if r.Method == "PUT" {
			var in schemacatalog.DescriptionWrite
			if !decode(w, r, &in) {
				return
			}
			out, e = s.options.Meaning.PutDescription(r.Context(), tenant, id, actor, in)
		} else {
			var in schemacatalog.RevisionRequest
			if !decode(w, r, &in) {
				return
			}
			out, e = s.options.Meaning.DeleteDescription(r.Context(), tenant, id, actor, in.ExpectedRevision)
		}
	}
	if e != nil {
		fail(w, e)
		return
	}
	send(w, 200, out)
}
func (s *Server) relation(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.meaningScope(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if !schemacatalog.ValidMeaningID(id) {
		fail(w, ErrInvalid)
		return
	}
	var out schemacatalog.DeclaredRelation
	var e error
	if r.Method == "GET" {
		if !empty(w, r) {
			return
		}
		out, e = s.options.Meaning.Relation(r.Context(), tenant, id)
	} else {
		action := r.PathValue("action")
		if r.Method == "PUT" {
			action = "write"
		} else if action != "approve" && action != "revoke" {
			fail(w, ErrInvalid)
			return
		}
		actor, ok := s.meaningActor(w, r, "relationship."+action)
		if !ok {
			return
		}
		if action == "write" {
			var in schemacatalog.RelationWrite
			if !decode(w, r, &in) {
				return
			}
			out, e = s.options.Meaning.PutRelation(r.Context(), tenant, id, actor, in)
		} else {
			var in schemacatalog.RevisionRequest
			if !decode(w, r, &in) {
				return
			}
			out, e = s.options.Meaning.TransitionRelation(r.Context(), tenant, id, actor, action, in.ExpectedRevision)
		}
	}
	if e != nil {
		fail(w, e)
		return
	}
	send(w, 200, out)
}
