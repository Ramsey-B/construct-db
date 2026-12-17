package lakerecords

import (
	"context"
	"encoding/json"
	"errors"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (a *CollectionAPI) executeJoinTree(ctx context.Context, c jsonprofile.Collection, in collectionapi.Query) (out collectionapi.Result, resultErr error) {
	// DuckDB can check read-after visibility inside the same exclusive engine
	// checkout that runs this statement. Capture still validates and pins the
	// native cut. Retained and cross-engine paths verify during capture.
	verifyDuringExecution := a.executor == nil && len(in.Plan.Relations) == 0
	return a.withJoinTree(ctx, c, in, verifyDuringExecution, func(cut QueryCut, catalog QueryCatalog, out collectionapi.Result) (collectionapi.Result, bool, error) {
		result, err := a.queryExecutor().Execute(ctx, cut, catalog, in.Plan, QueryLimits(in.Limits))
		if err != nil {
			return out, false, apiError(err)
		}
		out.Complete, out.Count, out.Sum = result.Complete, result.Count, result.Sum
		for _, row := range result.Records {
			out.Records = append(out.Records, collectionapi.QueryRecord{ID: row.ID, Raw: row.Raw})
		}
		if len(result.Groups) > 0 {
			out.Groups, err = json.Marshal(result.Groups)
		}
		return out, false, err
	})
}

// Resolve once against the captured source vector. A successful page callback
// may retain that cut durably; failed execution/authority checks always release it.
func (a *CollectionAPI) withJoinTree(ctx context.Context, c jsonprofile.Collection, in collectionapi.Query, verifyDuringExecution bool, run func(QueryCut, QueryCatalog, collectionapi.Result) (collectionapi.Result, bool, error)) (out collectionapi.Result, resultErr error) {
	var authority schemacatalog.RelationSetReader
	var declarations []schemacatalog.DeclaredRelation
	var err error
	if len(in.Plan.Relations) > 0 {
		var ok bool
		authority, ok = a.repo.(schemacatalog.RelationSetReader)
		if !ok {
			return out, collectionapi.ErrUnsupported
		}
		declarations, err = authority.GetRelations(ctx, c.TenantID, in.Plan.Relations)
		if err != nil {
			return out, apiError(err)
		}
	}
	versions := map[string]int64{}
	for _, v := range in.Relationships {
		versions[v.ID] = v.Revision
	}
	ids := map[string][]string{c.CollectionID: {}}
	catalog := QueryCatalog{Tenant: c.TenantID, Collections: map[string]QueryCollection{}, Relations: map[string]QueryRelation{}}
	for _, d := range declarations {
		if !schemacatalog.ExecutableRelationState(d.State) || versions[d.ID] != d.Revision {
			return out, collectionapi.ErrConflict
		}
		li, ri := pairIDs(d.Definition)
		ids[d.Definition.Left.Collection] = append(ids[d.Definition.Left.Collection], li...)
		ids[d.Definition.Right.Collection] = append(ids[d.Definition.Right.Collection], ri...)
		r := QueryRelation{Left: d.Definition.Left.Collection, Right: d.Definition.Right.Collection, KeyMode: d.Definition.KeyMode}
		for _, p := range d.Definition.Pairs {
			r.Pairs = append(r.Pairs, QueryPair{Left: p.Left, Right: p.Right, LeftTransform: p.LeftTransform, RightTransform: p.RightTransform})
		}
		catalog.Relations[d.ID] = r
	}
	if len(catalog.Relations) != len(in.Plan.Relations) || len(ids) != len(in.Collections) {
		return out, collectionapi.ErrInvalid
	}
	preds := append([]QueryPredicate{}, in.Plan.Predicates...)
	for _, b := range in.Plan.AnyOf {
		preds = append(preds, b.Predicates...)
	}
	for _, p := range preds {
		if _, ok := ids[p.Side]; !ok {
			return out, collectionapi.ErrUnsupported
		}
		ids[p.Side] = append(ids[p.Side], p.Field)
	}
	ids[c.CollectionID] = append(ids[c.CollectionID], in.Plan.GroupBy...)
	if in.Plan.OrderBy != nil && in.Plan.OrderBy.Field != "" {
		ids[c.CollectionID] = append(ids[c.CollectionID], in.Plan.OrderBy.Field)
	}
	if in.Plan.SumField != "" {
		ids[c.CollectionID] = append(ids[c.CollectionID], in.Plan.SumField)
	}
	collections := []string{}
	refs := []ReadAfter{}
	for _, v := range in.Collections {
		if _, ok := ids[v.Collection]; !ok {
			return out, collectionapi.ErrInvalid
		}
		col := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: v.Collection}
		if err = a.known(ctx, col); err != nil {
			return out, err
		}
		collections = append(collections, v.Collection)
		for _, after := range v.After {
			refs = append(refs, ReadAfter{Key: jsonprofile.RecordKey{Collection: col, RecordID: after.RecordID}, OperationID: after.OperationID})
		}
	}
	cut, err := a.captureExecution(ctx, c.TenantID, collections, refs, verifyDuringExecution)
	if err != nil {
		return out, apiError(err)
	}
	retain := false
	defer func() {
		if !retain || resultErr != nil {
			resultErr = errors.Join(resultErr, a.release(cut))
		}
		if resultErr != nil {
			out = collectionapi.Result{}
		}
	}()
	gens := map[string]schemacatalog.Generation{}
	for _, v := range in.Collections {
		unique := []string{}
		seen := map[string]bool{}
		for _, id := range ids[v.Collection] {
			if !seen[id] {
				unique = append(unique, id)
				seen[id] = true
			}
		}
		g, e := a.queryGeneration(ctx, cut, v.Collection, v.Generation, unique)
		if e != nil {
			return out, apiError(e)
		}
		gens[v.Collection] = g
		source, _ := cut.SchemaIdentity(v.Collection)
		catalog.Collections[v.Collection] = queryCollection(g, source)
		out.Collections = append(out.Collections, collectionapi.CollectionVersion{Collection: v.Collection, Generation: g.Revision, Source: source.Snapshot})
	}
	for _, d := range declarations {
		left, right := gens[d.Definition.Left.Collection], gens[d.Definition.Right.Collection]
		if d.State == "approved" {
			err = schemacatalog.ValidateApproved(d, left, right)
		} else if d.State == schemacatalog.AutomaticInferredState {
			err = a.validateInferredRelation(ctx, c.TenantID, d, left, right)
		} else {
			err = schemacatalog.ValidateSystemVerified(d, left, right)
			if err == nil && d.State == schemacatalog.AutomaticVerifiedState {
				var validation collectionapi.RelationshipValidation
				validation, err = a.validationAtCut(ctx, cut, d.Definition, left, right)
				assessment := validation.Assessment
				if err == nil && (!validation.Complete || (!assessment.LeftToRight && !assessment.RightToLeft)) {
					err = schemacatalog.ErrConflict
				}
			}
		}
		if err != nil {
			return out, apiError(err)
		}
	}
	out.Relationships = append([]collectionapi.RelationshipVersion{}, in.Relationships...)
	out.Generation = gens[c.CollectionID].Revision
	rootSource, _ := cut.SchemaIdentity(c.CollectionID)
	out.Source = rootSource.Snapshot
	out, retain, err = run(cut, catalog, out)
	if err != nil {
		return out, apiError(err)
	}
	if authority != nil {
		current, e := authority.GetRelations(ctx, c.TenantID, in.Plan.Relations)
		if e != nil {
			return out, apiError(e)
		}
		if len(current) != len(in.Relationships) {
			return out, collectionapi.ErrConflict
		}
		for _, d := range current {
			if !schemacatalog.ExecutableRelationState(d.State) || d.Revision != versions[d.ID] {
				return out, collectionapi.ErrConflict
			}
			if e := a.checkInferredDeclaration(ctx, c.TenantID, d); e != nil {
				return out, apiError(e)
			}
		}
	}
	return out, err
}
