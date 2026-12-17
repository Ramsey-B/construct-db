package lakerecords

import (
	"context"
	"errors"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Canonicalize legacy record plans to the existing tree contract, not SQL. The
// response exposes this exact bound plan for inspection/replay. The route scope
// remains bound to the cursor even when the selected output is the right side.
func (a *CollectionAPI) pageQuery(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Query, error) {
	if !collectionapi.ValidQueryBindings(c, q) || (queryspec.RecordPageRequest{Limits: q.Limits}).Validate(q.Plan) != nil {
		return q, collectionapi.ErrInvalid
	}
	if q.Plan.Version == queryspec.JoinTreeV1 {
		return q, nil
	}
	left, right := c.CollectionID, ""
	cols := []collectionapi.CollectionVersion{{Collection: left, Generation: q.Generation, After: q.After}}
	var rels []collectionapi.RelationshipVersion
	if q.Plan.Relation != "" {
		repo, err := a.meaning()
		if err != nil {
			return q, err
		}
		d, err := repo.GetRelation(ctx, c.TenantID, q.Plan.Relation)
		if err != nil {
			return q, apiError(err)
		}
		if !schemacatalog.ExecutableRelationState(d.State) || d.Revision != q.RelationshipRevision {
			return q, collectionapi.ErrConflict
		}
		if d.Definition.Left.Collection != left {
			return q, collectionapi.ErrInvalid
		}
		right = d.Definition.Right.Collection
		cols = append(cols, collectionapi.CollectionVersion{Collection: right, Generation: q.RightGeneration, After: q.RightAfter})
		rels = []collectionapi.RelationshipVersion{{ID: d.ID, Revision: d.Revision}}
	}
	p := q.Plan
	p.Predicates = append([]queryspec.Predicate{}, p.Predicates...)
	for i := range p.Predicates {
		switch p.Predicates[i].Side {
		case "left":
			p.Predicates[i].Side = left
		case "right":
			if right == "" {
				return q, collectionapi.ErrInvalid
			}
			p.Predicates[i].Side = right
		default:
			return q, collectionapi.ErrInvalid
		}
	}
	switch p.Output {
	case "left":
		p.Collection = left
	case "right":
		if right == "" {
			return q, collectionapi.ErrInvalid
		}
		p.Collection = right
	default:
		return q, collectionapi.ErrInvalid
	}
	p.Version, p.Output = queryspec.JoinTreeV1, p.Collection
	if p.Relation != "" {
		p.Relations = []string{p.Relation}
		p.Relation = ""
	}
	return collectionapi.Query{Plan: p, Collections: cols, Relationships: rels, Limits: q.Limits}, nil
}

func publicRecordPage(p QueryRecordPage, binding collectionapi.Result, q collectionapi.Query) collectionapi.RecordPage {
	out := collectionapi.RecordPage{PageComplete: p.PageComplete, Returned: p.Returned, Bytes: p.Bytes, HasMore: p.HasMore, Collections: binding.Collections, Relationships: binding.Relationships, ExecutedQueries: []collectionapi.Query{q}, Records: []collectionapi.QueryRecord{}}
	for _, r := range p.Records {
		out.Records = append(out.Records, collectionapi.QueryRecord{ID: r.ID, Raw: r.Raw})
	}
	return out
}

func pageError(err error) error {
	if errors.Is(err, ErrQueryCut) {
		return collectionapi.ErrCursorExpired
	}
	return apiError(err)
}

func (a *CollectionAPI) StartRecordPage(ctx context.Context, c jsonprofile.Collection, in collectionapi.Query) (out collectionapi.RecordPage, err error) {
	if !in.Plan.WithinGraphBudget() {
		return out, collectionapi.ErrBudget
	}
	q, err := a.pageQuery(ctx, c, in)
	if err != nil {
		return out, err
	}
	root := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: q.Plan.Collection}
	_, err = a.withJoinTree(ctx, root, q, false, func(cut QueryCut, cat QueryCatalog, binding collectionapi.Result) (collectionapi.Result, bool, error) {
		p, e := a.queryExecutor().ExecuteRecordPage(ctx, cut, cat, q.Plan, queryspec.RecordPageRequest{Limits: q.Limits})
		if e != nil {
			return binding, false, pageError(e)
		}
		out = publicRecordPage(p, binding, q)
		out.CursorCollection = c.CollectionID
		if !p.HasMore {
			return binding, false, nil
		}
		s, e := a.saveRecordCursor(ctx, c, q, cat, binding, cut)
		if e != nil {
			return binding, false, e
		}
		out.NextCursor, out.ExpiresAt = s.token(p.NextAfterID), s.Until
		return binding, true, nil
	})
	if err != nil {
		return collectionapi.RecordPage{}, pageError(err)
	}
	return out, nil
}

func (a *CollectionAPI) checkCursorAuthority(ctx context.Context, s recordCursorState) error {
	if err := a.cursorStillLive(ctx, s); err != nil {
		return err
	}
	if len(s.Query.Relationships) == 0 {
		return nil
	}
	repo, ok := a.repo.(schemacatalog.RelationSetReader)
	if !ok {
		return collectionapi.ErrUnsupported
	}
	current, err := repo.GetRelations(ctx, s.Scope.TenantID, s.Query.Plan.Relations)
	if err != nil {
		return apiError(err)
	}
	if len(current) != len(s.Query.Relationships) {
		return collectionapi.ErrConflict
	}
	versions := map[string]int64{}
	for _, v := range s.Query.Relationships {
		versions[v.ID] = v.Revision
	}
	for _, d := range current {
		if !schemacatalog.ExecutableRelationState(d.State) || versions[d.ID] != d.Revision {
			return collectionapi.ErrConflict
		}
		if err := a.checkInferredDeclaration(ctx, s.Scope.TenantID, d); err != nil {
			return apiError(err)
		}
	}
	return nil
}

func (a *CollectionAPI) ContinueRecordPage(ctx context.Context, c jsonprofile.Collection, token string) (collectionapi.RecordPage, error) {
	s, after, err := a.loadRecordCursor(ctx, c, token)
	if err != nil {
		return collectionapi.RecordPage{}, err
	}
	if s.Metadata != nil && s.ParentID == "" {
		return collectionapi.RecordPage{}, collectionapi.ErrInvalid
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.RecordPage{}, err
	}
	cat := s.Catalog
	if s.ParentID != "" {
		cat, err = a.snapshotQueryCatalog(ctx, s, s.Query)
		if err != nil {
			return collectionapi.RecordPage{}, err
		}
	}
	p, err := a.queryExecutor().ExecuteRecordPage(ctx, s.cut(a.reader), cat, s.Query.Plan, queryspec.RecordPageRequest{AfterID: after, Limits: s.Query.Limits})
	if err != nil {
		return collectionapi.RecordPage{}, pageError(err)
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.RecordPage{}, err
	}
	out := publicRecordPage(p, s.Binding, s.Query)
	out.CursorCollection = c.CollectionID
	out.ExpiresAt = s.Until
	if s.ParentID != "" {
		out.Snapshot = &s.Metadata.Reference
	}
	if p.HasMore {
		out.NextCursor = s.token(p.NextAfterID)
	}
	// Keep the fixed-lifetime session after the last page so a lost response can
	// be replayed. Explicit close or autonomous expiry reclaims it; never slide TTL.
	return out, nil
}

func (a *CollectionAPI) CloseRecordPage(ctx context.Context, c jsonprofile.Collection, token string) error {
	s, _, err := a.loadRecordCursor(ctx, c, token)
	if err != nil {
		return err
	}
	if s.Metadata != nil && s.ParentID == "" {
		return collectionapi.ErrInvalid
	}
	return a.closeRecordCursor(ctx, s)
}

var _ collectionapi.RecordPager = (*CollectionAPI)(nil)
