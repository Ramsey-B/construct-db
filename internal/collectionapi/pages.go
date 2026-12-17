package collectionapi

import (
	"context"
	"net/http"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// RecordPage intentionally has no whole-result count or complete flag.
// Raw-payload bytes exclude response framing; aggregates use the ordinary executor.
type RecordPage struct {
	Snapshot         *QuerySnapshot        `json:"snapshot,omitempty"`
	PageComplete     bool                  `json:"page_complete"`
	Returned         int                   `json:"returned"`
	Bytes            int                   `json:"bytes"`
	HasMore          bool                  `json:"has_more"`
	NextCursor       string                `json:"next_cursor,omitempty"`
	CursorCollection string                `json:"cursor_collection,omitempty"`
	ExpiresAt        time.Time             `json:"expires_at,omitempty"`
	Records          []QueryRecord         `json:"records"`
	Collections      []CollectionVersion   `json:"collections"`
	Relationships    []RelationshipVersion `json:"relationships,omitempty"`
	ExecutedQueries  []Query               `json:"executed_queries"`
}

// RecordPager is optional and independent of the storage engine and model.
// Continuation accepts only the issued token, never replacement query semantics.
type RecordPager interface {
	StartRecordPage(context.Context, jsonprofile.Collection, Query) (RecordPage, error)
	ContinueRecordPage(context.Context, jsonprofile.Collection, string) (RecordPage, error)
	CloseRecordPage(context.Context, jsonprofile.Collection, string) error
}

func (s *Server) recordPage(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	pager, ok := s.executor.(RecordPager)
	if !ok {
		fail(w, ErrUnsupported)
		return
	}
	var out RecordPage
	var err error
	switch r.PathValue("action") {
	case "start":
		var q Query
		if !decode(w, r, &q) {
			return
		}
		if !ValidQueryBindings(c, q) || (queryspec.RecordPageRequest{Limits: q.Limits}).Validate(q.Plan) != nil {
			fail(w, ErrInvalid)
			return
		}
		out, err = pager.StartRecordPage(r.Context(), c, q)
	case "continue", "close":
		var in struct {
			Cursor string `json:"cursor"`
		}
		if !decode(w, r, &in) {
			return
		}
		if len(in.Cursor) == 0 || len(in.Cursor) > 8192 {
			fail(w, ErrInvalid)
			return
		}
		if r.PathValue("action") == "close" {
			err = pager.CloseRecordPage(r.Context(), c, in.Cursor)
			if err != nil {
				fail(w, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		out, err = pager.ContinueRecordPage(r.Context(), c, in.Cursor)
	default:
		fail(w, ErrMissing)
		return
	}
	if err != nil {
		fail(w, err)
		return
	}
	send(w, http.StatusOK, out)
}
