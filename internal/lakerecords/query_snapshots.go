package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const querySnapshotPrefix = "qs1."

func snapshotReference(s recordCursorState) *collectionapi.QuerySnapshot {
	return &collectionapi.QuerySnapshot{Collection: s.Scope.CollectionID, Token: querySnapshotPrefix + s.token("snapshot"), ExpiresAt: s.Until}
}

// Uses the existing retained-cut store, quotas, pin protection and cleanup.
// Sessions reference a shared indexed historical schema, not a full field copy.
func (a *CollectionAPI) StartQuerySnapshot(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Result, error) {
	if !collectionapi.ValidQueryBindings(c, q) {
		return collectionapi.Result{}, collectionapi.ErrInvalid
	}
	if q.Plan.Version != queryspec.JoinTreeV1 {
		return collectionapi.Result{}, collectionapi.ErrUnsupported
	}
	if !q.Plan.WithinGraphBudget() {
		return collectionapi.Result{}, collectionapi.ErrBudget
	}
	history, ok := a.repo.(schemacatalog.History)
	if !ok {
		return collectionapi.Result{}, collectionapi.ErrUnsupported
	}
	return a.withJoinTree(ctx, c, q, false, func(cut QueryCut, cat QueryCatalog, binding collectionapi.Result) (collectionapi.Result, bool, error) {
		m := collectionapi.SnapshotMetadata{SchemaReferences: true, Query: q, Schemas: map[string]collectionapi.SnapshotSchema{}}
		var until time.Time
		for _, col := range q.Collections {
			key := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: col.Collection}
			g, deadline, err := history.RetainGeneration(ctx, key, col.Generation, until)
			if err != nil {
				return binding, false, historyError(err)
			}
			until = deadline
			id, err := cut.SchemaIdentity(col.Collection)
			if err != nil {
				return binding, false, pageError(err)
			}
			if g.Revision != col.Generation || requireQueryGeneration(g, id) != nil {
				return binding, false, collectionapi.ErrConflict
			}
			m.Schemas[col.Collection] = collectionapi.SnapshotSchema{Header: collectionapi.Schema{State: "ready", Generation: g.Revision, Source: g.Profile.Source.Snapshot, CatalogSource: g.Profile.Source.Snapshot, Complete: true, RecordsSeen: g.Profile.RecordsSeen, RecordsProfiled: g.Profile.RecordsProfiled}}
		}
		m.Reference.ExpiresAt = until
		if q.Plan.Mode == "records" {
			// Execute the first bounded page directly, on this same captured cut.
			// Unlike generic overflow fallback, no failed whole-result scan or
			// second capture is needed. A fitting page is still a whole answer.
			p, err := a.queryExecutor().ExecuteRecordPage(ctx, cut, cat, q.Plan, queryspec.RecordPageRequest{Limits: q.Limits})
			if err != nil {
				return binding, false, pageError(err)
			}
			states, err := a.saveRecordCursors(ctx, c, q, cat, binding, cut, nil, p.HasMore, m)
			if err != nil {
				return binding, false, err
			}
			ref := snapshotReference(states[0])
			if p.HasMore {
				page := publicRecordPage(p, binding, q)
				page.Snapshot, page.CursorCollection, page.ExpiresAt = ref, c.CollectionID, ref.ExpiresAt
				page.NextCursor = states[1].token(p.NextAfterID)
				return collectionapi.Result{Page: &page}, true, nil
			}
			out, err := snapshotResult(QueryResult{Complete: true, Count: int64(p.Returned), Records: p.Records}, binding, q)
			out.Snapshot = ref
			return out, true, err
		}
		result, err := a.queryExecutor().Execute(ctx, cut, cat, q.Plan, QueryLimits(q.Limits))
		if err != nil {
			return binding, false, pageError(err)
		}
		out, err := snapshotResult(result, binding, q)
		if err != nil {
			return binding, false, err
		}
		state, err := a.saveRecordCursor(ctx, c, q, cat, binding, cut, m)
		if err != nil {
			return binding, false, err
		}
		out.Snapshot = snapshotReference(state)
		return out, true, nil
	})
}

func snapshotResult(result QueryResult, binding collectionapi.Result, q collectionapi.Query) (collectionapi.Result, error) {
	if !result.Complete {
		return collectionapi.Result{}, collectionapi.ErrBudget
	}
	// Result identity follows the requested output root, not the retained route.
	for _, c := range binding.Collections {
		if c.Collection == q.Plan.Collection {
			binding.Generation, binding.Source = c.Generation, c.Source
		}
	}
	binding.Complete, binding.Count, binding.Sum = result.Complete, result.Count, result.Sum
	for _, r := range result.Records {
		binding.Records = append(binding.Records, collectionapi.QueryRecord{ID: r.ID, Raw: r.Raw})
	}
	if len(result.Groups) > 0 {
		wire, err := json.Marshal(result.Groups)
		if err != nil {
			return collectionapi.Result{}, err
		}
		binding.Groups = wire
	}
	return binding, nil
}

func (a *CollectionAPI) loadQuerySnapshot(ctx context.Context, c jsonprofile.Collection, token string) (recordCursorState, error) {
	if !strings.HasPrefix(token, querySnapshotPrefix) {
		return recordCursorState{}, collectionapi.ErrInvalid
	}
	s, marker, err := a.loadRecordCursor(ctx, c, strings.TrimPrefix(token, querySnapshotPrefix))
	if err != nil {
		return s, err
	}
	if marker != "snapshot" || s.Metadata == nil || s.ParentID != "" {
		return s, collectionapi.ErrInvalid
	}
	return s, nil
}
func (a *CollectionAPI) ReadQuerySnapshot(ctx context.Context, c jsonprofile.Collection, token string) (collectionapi.SnapshotMetadata, error) {
	s, err := a.loadQuerySnapshot(ctx, c, token)
	if err != nil {
		return collectionapi.SnapshotMetadata{}, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.SnapshotMetadata{}, err
	}
	m := *s.Metadata
	m.Reference = *snapshotReference(s)
	return m, nil
}
func (a *CollectionAPI) ExecuteQuerySnapshot(ctx context.Context, c jsonprofile.Collection, token string, q collectionapi.Query) (collectionapi.Result, error) {
	s, err := a.loadQuerySnapshot(ctx, c, token)
	if err != nil {
		return collectionapi.Result{}, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.Result{}, err
	}
	if !collectionapi.SnapshotQueryCompatible(c.TenantID, s.Query, q) {
		return collectionapi.Result{}, collectionapi.ErrInvalid
	}
	cat, err := a.snapshotQueryCatalog(ctx, s, q)
	if err != nil {
		return collectionapi.Result{}, err
	}
	result, err := a.queryExecutor().Execute(ctx, s.cut(a.reader), cat, q.Plan, QueryLimits(q.Limits))
	if err != nil {
		return collectionapi.Result{}, pageError(err)
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.Result{}, err
	}
	out, err := snapshotResult(result, s.Binding, q)
	if err == nil {
		out.Snapshot = snapshotReference(s)
	}
	return out, err
}
func (a *CollectionAPI) CloseQuerySnapshot(ctx context.Context, c jsonprofile.Collection, token string) error {
	s, err := a.loadQuerySnapshot(ctx, c, token)
	if err != nil {
		return err
	}
	return a.closeRecordCursor(ctx, s)
}

var _ collectionapi.SnapshotExecutor = (*CollectionAPI)(nil)

func historyError(err error) error {
	if errors.Is(err, schemacatalog.ErrHistoryExpired) {
		return collectionapi.ErrCursorExpired
	}
	return apiError(err)
}

func (a *CollectionAPI) snapshotQueryCatalog(ctx context.Context, s recordCursorState, q collectionapi.Query) (QueryCatalog, error) {
	if !s.Metadata.SchemaReferences {
		return s.Catalog, nil
	} // existing short-lived tokens
	history, ok := a.repo.(schemacatalog.History)
	if !ok {
		return QueryCatalog{}, collectionapi.ErrUnsupported
	}
	cat := QueryCatalog{Tenant: s.Scope.TenantID, Collections: map[string]QueryCollection{}, Relations: s.Catalog.Relations}
	ids := map[string]map[string]bool{}
	for _, col := range q.Collections {
		ids[col.Collection] = map[string]bool{}
	}
	add := func(col, id string) bool {
		if ids[col] == nil {
			return false
		}
		ids[col][id] = true
		return true
	}
	for _, r := range cat.Relations {
		for _, p := range r.Pairs {
			for _, id := range schemacatalog.KeyFields(p.Left, p.LeftTransform) {
				if !add(r.Left, id) {
					return cat, collectionapi.ErrInvalid
				}
			}
			for _, id := range schemacatalog.KeyFields(p.Right, p.RightTransform) {
				if !add(r.Right, id) {
					return cat, collectionapi.ErrInvalid
				}
			}
		}
	}
	predicates := append([]QueryPredicate{}, q.Plan.Predicates...)
	for _, b := range q.Plan.AnyOf {
		predicates = append(predicates, b.Predicates...)
	}
	for _, p := range predicates {
		if !add(p.Side, p.Field) {
			return cat, collectionapi.ErrInvalid
		}
	}
	if q.Plan.OrderBy != nil && q.Plan.OrderBy.Field != "" && !add(q.Plan.Collection, q.Plan.OrderBy.Field) {
		return QueryCatalog{}, collectionapi.ErrInvalid
	}
	for _, id := range q.Plan.GroupBy {
		if !add(q.Plan.Collection, id) {
			return cat, collectionapi.ErrInvalid
		}
	}
	if q.Plan.SumField != "" && !add(q.Plan.Collection, q.Plan.SumField) {
		return cat, collectionapi.ErrInvalid
	}
	for _, col := range q.Collections {
		wanted := []string{}
		for id := range ids[col.Collection] {
			wanted = append(wanted, id)
		}
		g, err := history.LookupGeneration(ctx, jsonprofile.Collection{TenantID: s.Scope.TenantID, CollectionID: col.Collection}, col.Generation, wanted)
		if err != nil {
			return cat, historyError(err)
		}
		if err = a.requireSnapshotGeneration(s, col.Collection, g); err != nil {
			return cat, err
		}
		source, _ := s.cut(a.reader).SchemaIdentity(col.Collection)
		cat.Collections[col.Collection] = queryCollection(g, source)
	}
	return cat, nil
}

func (a *CollectionAPI) requireSnapshotGeneration(s recordCursorState, col string, g schemacatalog.Generation) error {
	id, err := s.cut(a.reader).SchemaIdentity(col)
	want, ok := s.Metadata.Schemas[col]
	if err != nil || !ok || g.Revision != want.Header.Generation || g.Profile.Source.Snapshot != want.Header.Source || requireQueryGeneration(g, id) != nil {
		return collectionapi.ErrConflict
	}
	return nil
}

func (a *CollectionAPI) snapshotFieldScope(ctx context.Context, c jsonprofile.Collection, token, col string, generation int64) (recordCursorState, schemacatalog.History, error) {
	s, err := a.loadQuerySnapshot(ctx, c, token)
	if err != nil {
		return s, nil, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return s, nil, err
	}
	h, ok := s.Metadata.Schemas[col]
	if !ok || h.Header.Generation != generation {
		return s, nil, collectionapi.ErrInvalid
	}
	history, ok := a.repo.(schemacatalog.History)
	if !ok || !s.Metadata.SchemaReferences {
		return s, nil, collectionapi.ErrUnsupported
	}
	return s, history, nil
}

func (a *CollectionAPI) QuerySnapshotFields(ctx context.Context, c jsonprofile.Collection, token, col string, q collectionapi.FieldSearch) (collectionapi.FieldPage, error) {
	s, history, err := a.snapshotFieldScope(ctx, c, token, col, q.Generation)
	if err != nil {
		return collectionapi.FieldPage{}, err
	}
	p, err := history.SearchGeneration(ctx, jsonprofile.Collection{TenantID: c.TenantID, CollectionID: col}, schemacatalog.Search{Revision: q.Generation, Text: q.Text, Type: q.Type, AfterPath: q.AfterPath, Limit: q.Limit})
	if err != nil {
		return collectionapi.FieldPage{}, historyError(err)
	}
	if err = a.requireSnapshotGeneration(s, col, p.Header); err != nil {
		return collectionapi.FieldPage{}, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.FieldPage{}, err
	}
	return collectionapi.FieldPage{Generation: p.Header.Revision, Source: p.Header.Profile.Source.Snapshot, CoverageComplete: p.Header.Profile.Complete, Fields: p.Fields, NextPath: p.NextPath}, nil
}

func (a *CollectionAPI) QuerySnapshotField(ctx context.Context, c jsonprofile.Collection, token, col string, generation int64, id string) (collectionapi.FieldPage, error) {
	s, history, err := a.snapshotFieldScope(ctx, c, token, col, generation)
	if err != nil {
		return collectionapi.FieldPage{}, err
	}
	g, err := history.LookupGeneration(ctx, jsonprofile.Collection{TenantID: c.TenantID, CollectionID: col}, generation, []string{id})
	if err != nil {
		return collectionapi.FieldPage{}, historyError(err)
	}
	if err = a.requireSnapshotGeneration(s, col, g); err != nil {
		return collectionapi.FieldPage{}, err
	}
	if err = a.checkCursorAuthority(ctx, s); err != nil {
		return collectionapi.FieldPage{}, err
	}
	return collectionapi.FieldPage{Generation: g.Revision, Source: g.Profile.Source.Snapshot, CoverageComplete: g.Profile.Complete, Fields: g.Profile.Fields}, nil
}

var _ collectionapi.SnapshotFieldReader = (*CollectionAPI)(nil)
