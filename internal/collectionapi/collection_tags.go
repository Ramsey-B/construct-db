package collectionapi

import (
	"errors"
	"net/http"

	"jsonstorage/internal/schemacatalog"
)

func (s *Server) collectionTags(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	if s.options.CollectionTags == nil {
		fail(w, ErrUnsupported)
		return
	}
	var out schemacatalog.CollectionTags
	var err error
	if r.Method == http.MethodGet {
		out, err = s.options.CollectionTags.GetCollectionTags(r.Context(), c)
	} else {
		actor, ok := s.meaningActor(w, r, "collection.tags.write")
		if !ok {
			return
		}
		// Pointers distinguish replacement with [] from an omitted/null tag set
		// and prevent accidentally treating a missing revision as create.
		var in struct {
			ExpectedRevision *int64    `json:"expected_revision"`
			Tags             *[]string `json:"tags"`
		}
		if !decode(w, r, &in) {
			return
		}
		if in.ExpectedRevision == nil || *in.ExpectedRevision < 0 || in.Tags == nil {
			fail(w, ErrInvalid)
			return
		}
		tags, e := schemacatalog.NormalizeCollectionTags(*in.Tags)
		if e != nil {
			fail(w, ErrInvalid)
			return
		}
		out, err = s.options.CollectionTags.PutCollectionTags(r.Context(), c, actor, schemacatalog.CollectionTagsWrite{ExpectedRevision: *in.ExpectedRevision, Tags: tags})
	}
	if errors.Is(err, schemacatalog.ErrConflict) {
		err = ErrConflict
	}
	if errors.Is(err, schemacatalog.ErrSearch) {
		err = ErrInvalid
	}
	if err != nil {
		fail(w, err)
		return
	}
	send(w, http.StatusOK, out)
}
