package collectionapi

import (
	"context"
	"net/http"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Opaque, tenant/route-bound retained-query reference. Expiry is descriptive;
// the implementing store must check its own authoritative fixed lifetime.
type QuerySnapshot struct {
	Collection string    `json:"collection"`
	Token      string    `json:"token"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// Trusted server metadata, never accepted from the caller/model. The historical
// field contracts and data cut must be captured together, without raw examples.
type SnapshotSchema struct {
	Header Schema
	// Only old, already-issued five-minute sessions embed fields. New sessions
	// carry generation references and use SnapshotFieldReader exclusively.
	Fields []jsonprofile.Field
}
type SnapshotMetadata struct {
	SchemaReferences bool
	Reference        QuerySnapshot
	Query            Query
	Schemas          map[string]SnapshotSchema
}

// Historical metadata navigation is separate from data execution, with bounded
// pages/exact lookups. Scope/token authorize the session; collection is one member.
type SnapshotFieldReader interface {
	QuerySnapshotFields(context.Context, jsonprofile.Collection, string, string, FieldSearch) (FieldPage, error)
	QuerySnapshotField(context.Context, jsonprofile.Collection, string, string, int64, string) (FieldPage, error)
}
type SnapshotExecutor interface {
	// Raw starts may return Result.Page, preserving the full retained selection.
	// Whole-result ExecuteQuerySnapshot never substitutes a partial page.
	StartQuerySnapshot(context.Context, jsonprofile.Collection, Query) (Result, error)
	ReadQuerySnapshot(context.Context, jsonprofile.Collection, string) (SnapshotMetadata, error)
	ExecuteQuerySnapshot(context.Context, jsonprofile.Collection, string, Query) (Result, error)
	CloseQuerySnapshot(context.Context, jsonprofile.Collection, string) error
}

// Optional historical raw paging, independent of the engine and model provider.
// Implementations retain the parent's fixed lifetime and selection constraints.
type SnapshotRecordPager interface {
	StartQuerySnapshotPage(context.Context, jsonprofile.Collection, string, Query) (RecordPage, error)
}

func validQuerySnapshot(s QuerySnapshot) bool {
	return (jsonprofile.Collection{TenantID: "validation", CollectionID: s.Collection}).Validate() == nil && len(s.Token) > 0 && len(s.Token) <= 8192
}

// Snapshot follow-ups cannot add an unpinned source or new write minimum. Query
// limits/output/aggregates may change, but inherited selection cannot disappear.
func SnapshotQueryCompatible(tenant string, prior, next Query) bool {
	if !ValidQueryBindings(jsonprofile.Collection{TenantID: tenant, CollectionID: next.Plan.Collection}, next) || !next.Plan.WithinGraphBudget() || !preservesFollowUp(&QuestionFollowUp{Query: prior}, next) || len(prior.Collections) != len(next.Collections) || len(prior.Relationships) != len(next.Relationships) {
		return false
	}
	for _, old := range prior.Collections {
		found := false
		for _, c := range next.Collections {
			if c.Collection != old.Collection {
				continue
			}
			if c.Generation != old.Generation || len(c.After) != len(old.After) {
				return false
			}
			for _, a := range c.After {
				exists := false
				for _, b := range old.After {
					exists = exists || a == b
				}
				if !exists {
					return false
				}
			}
			found = true
		}
		if !found {
			return false
		}
	}
	return true
}

type retainingExecutor struct {
	Executor
	snapshots SnapshotExecutor
}

func (e retainingExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	return e.snapshots.StartQuerySnapshot(ctx, c, q)
}

type snapshotExecutor struct {
	port  SnapshotExecutor
	scope jsonprofile.Collection
	token string
}

func (e snapshotExecutor) Execute(ctx context.Context, _ jsonprofile.Collection, q Query) (Result, error) {
	return e.port.ExecuteQuerySnapshot(ctx, e.scope, e.token, q)
}

func (e snapshotExecutor) StartRecordPage(ctx context.Context, _ jsonprofile.Collection, q Query) (RecordPage, error) {
	if p, ok := e.port.(SnapshotRecordPager); ok {
		return p.StartQuerySnapshotPage(ctx, e.scope, e.token, q)
	}
	return RecordPage{}, ErrUnsupported
}
func (e snapshotExecutor) ContinueRecordPage(ctx context.Context, _ jsonprofile.Collection, token string) (RecordPage, error) {
	if p, ok := e.port.(RecordPager); ok {
		return p.ContinueRecordPage(ctx, e.scope, token)
	}
	return RecordPage{}, ErrUnsupported
}
func (e snapshotExecutor) CloseRecordPage(ctx context.Context, _ jsonprofile.Collection, token string) error {
	if p, ok := e.port.(RecordPager); ok {
		return p.CloseRecordPage(ctx, e.scope, token)
	}
	return ErrUnsupported
}

type snapshotCatalog struct {
	tenant   string
	metadata SnapshotMetadata
	reader   SnapshotFieldReader
}

func (c snapshotCatalog) Schema(_ context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	if col.TenantID != c.tenant {
		return Schema{}, ErrMissing
	}
	s, ok := c.metadata.Schemas[col.CollectionID]
	if !ok {
		return Schema{}, ErrUnsupported
	}
	for _, a := range after {
		found := false
		for _, v := range c.metadata.Query.Collections {
			if v.Collection == col.CollectionID {
				for _, b := range v.After {
					found = found || a == b
				}
			}
		}
		if !found {
			return Schema{}, ErrVisibility
		}
	}
	return s.Header, nil
}
func (c snapshotCatalog) Fields(ctx context.Context, col jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	h, err := c.Schema(ctx, col, nil)
	if err != nil {
		return FieldPage{}, err
	}
	if h.Generation != q.Generation || q.Limit < 1 || q.Limit > 100 {
		return FieldPage{}, ErrInvalid
	}
	if c.metadata.SchemaReferences {
		if c.reader == nil {
			return FieldPage{}, ErrUnsupported
		}
		r := c.metadata.Reference
		return c.reader.QuerySnapshotFields(ctx, jsonprofile.Collection{TenantID: c.tenant, CollectionID: r.Collection}, r.Token, col.CollectionID, q)
	}
	p := FieldPage{Generation: h.Generation, Source: h.Source, CoverageComplete: h.Complete, Fields: []jsonprofile.Field{}}
	for _, f := range c.metadata.Schemas[col.CollectionID].Fields {
		if f.Path <= q.AfterPath || !strings.Contains(strings.ToLower(f.Path), strings.ToLower(q.Text)) || (q.Type != "" && f.Types[q.Type] <= 0) {
			continue
		}
		if len(p.Fields) == q.Limit {
			p.NextPath = p.Fields[len(p.Fields)-1].Path
			break
		}
		p.Fields = append(p.Fields, f)
	}
	return p, nil
}
func (c snapshotCatalog) FieldByID(ctx context.Context, col jsonprofile.Collection, generation int64, id string) (FieldPage, error) {
	h, err := c.Schema(ctx, col, nil)
	if err != nil {
		return FieldPage{}, err
	}
	if h.Generation != generation {
		return FieldPage{}, ErrConflict
	}
	if c.metadata.SchemaReferences {
		if c.reader == nil {
			return FieldPage{}, ErrUnsupported
		}
		r := c.metadata.Reference
		return c.reader.QuerySnapshotField(ctx, jsonprofile.Collection{TenantID: c.tenant, CollectionID: r.Collection}, r.Token, col.CollectionID, generation, id)
	}
	for _, f := range c.metadata.Schemas[col.CollectionID].Fields {
		if f.ID == id {
			return FieldPage{Generation: generation, Source: h.Source, CoverageComplete: h.Complete, Fields: []jsonprofile.Field{f}}, nil
		}
	}
	return FieldPage{}, ErrMissing
}

func (s *Server) answerSnapshot(ctx context.Context, tenant string, in QuestionRequest) (QuestionResult, error) {
	f := in.FollowUp
	port, ok := s.executor.(SnapshotExecutor)
	if !ok || f == nil || f.Snapshot == nil {
		return QuestionResult{}, ErrUnsupported
	}
	scope := jsonprofile.Collection{TenantID: tenant, CollectionID: f.Snapshot.Collection}
	m, err := port.ReadQuerySnapshot(ctx, scope, f.Snapshot.Token)
	if err != nil {
		return QuestionResult{}, err
	}
	if !SnapshotQueryCompatible(tenant, m.Query, f.Query) {
		return QuestionResult{}, ErrInvalid
	}
	bound := *s
	fields, _ := s.executor.(SnapshotFieldReader)
	if m.SchemaReferences && fields == nil {
		return QuestionResult{}, ErrUnsupported
	}
	bound.catalog = snapshotCatalog{tenant: tenant, metadata: m, reader: fields}
	bound.questionCache = nil
	bound.executor = snapshotExecutor{port: port, scope: scope, token: f.Snapshot.Token}
	// An explicit retained vector is already resolved scope, not tenant discovery.
	if len(in.Scope) == 0 {
		for _, c := range f.Query.Collections {
			in.Scope = append(in.Scope, QuestionScope{Collection: c.Collection, After: c.After})
		}
	}
	if len(in.Scope) != len(f.Query.Collections) {
		return QuestionResult{}, ErrUnsupported
	}
	in.Discover = false
	validation := in
	copy := *f
	copy.DataPolicy = "current"
	validation.FollowUp = &copy
	if err := bound.validateFollowUp(ctx, tenant, validation); err != nil {
		return QuestionResult{}, err
	}
	return bound.answer(ctx, tenant, in, func(jsonprofile.Collection, string) bool { return false })
}

func (s *Server) querySnapshot(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	port, ok := s.executor.(SnapshotExecutor)
	if !ok {
		fail(w, ErrUnsupported)
		return
	}
	var out Result
	var err error
	switch r.PathValue("action") {
	case "fields":
		reader, ok := port.(SnapshotFieldReader)
		if !ok {
			fail(w, ErrUnsupported)
			return
		}
		var in struct {
			Token      string      `json:"token"`
			Collection string      `json:"collection"`
			Search     FieldSearch `json:"search"`
		}
		if !decode(w, r, &in) {
			return
		}
		if len(in.Token) == 0 || len(in.Token) > 8192 || in.Search.Generation < 1 || in.Search.Limit < 1 || in.Search.Limit > 100 || len(in.Search.AfterPath) > 4096 || len(in.Search.Text) > 256 {
			fail(w, ErrInvalid)
			return
		}
		fields, err := reader.QuerySnapshotFields(r.Context(), c, in.Token, in.Collection, in.Search)
		if err != nil {
			fail(w, err)
			return
		}
		// This route has the same schema-only disclosure contract as fields/search.
		fields.Fields = append([]jsonprofile.Field{}, fields.Fields...)
		for i := range fields.Fields {
			fields.Fields[i].Examples = nil
		}
		send(w, http.StatusOK, fields)
		return
	case "start":
		var q Query
		if !decode(w, r, &q) {
			return
		}
		out, err = port.StartQuerySnapshot(r.Context(), c, q)
		if err == nil {
			out.ExecutedQueries = []Query{q}
		}
	case "execute", "page", "close":
		var in struct {
			Token string `json:"token"`
			Query *Query `json:"query,omitempty"`
		}
		if !decode(w, r, &in) {
			return
		}
		if len(in.Token) == 0 || len(in.Token) > 8192 {
			fail(w, ErrInvalid)
			return
		}
		if r.PathValue("action") == "close" {
			if in.Query != nil {
				fail(w, ErrInvalid)
				return
			}
			if err = port.CloseQuerySnapshot(r.Context(), c, in.Token); err != nil {
				fail(w, err)
				return
			}
			w.WriteHeader(204)
			return
		}
		if in.Query == nil {
			fail(w, ErrInvalid)
			return
		}
		if r.PathValue("action") == "page" {
			pager, ok := port.(SnapshotRecordPager)
			if !ok {
				fail(w, ErrUnsupported)
				return
			}
			page, e := pager.StartQuerySnapshotPage(r.Context(), c, in.Token, *in.Query)
			if e != nil {
				fail(w, e)
				return
			}
			send(w, 200, page)
			return
		}
		out, err = port.ExecuteQuerySnapshot(r.Context(), c, in.Token, *in.Query)
		if err == nil {
			out.ExecutedQueries = []Query{*in.Query}
		}
	default:
		fail(w, ErrMissing)
		return
	}
	if err != nil {
		if s.options.ObserveQueryFailure != nil {
			s.options.ObserveQueryFailure(err)
		}
		fail(w, err)
		return
	}
	if out.Page != nil {
		// Only snapshot creation can return a first page. Whole-result replay
		// keeps its contract; never serialize a page as count=0/complete=false.
		if r.PathValue("action") != "start" || !out.Page.PageComplete || out.Page.Snapshot == nil || len(out.Page.ExecutedQueries) != 1 {
			fail(w, ErrBudget)
			return
		}
		send(w, 200, out.Page)
		return
	}
	send(w, 200, out)
}
