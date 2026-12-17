package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (a *CollectionAPI) meaning() (schemacatalog.MeaningRepository, error) {
	r, ok := a.repo.(schemacatalog.MeaningRepository)
	if !ok {
		return nil, collectionapi.ErrUnsupported
	}
	return r, nil
}
func (a *CollectionAPI) Description(ctx context.Context, tenant, id string) (schemacatalog.Description, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.Description{}, e
	}
	d, e := r.GetDescription(ctx, tenant, id)
	return d, apiError(e)
}
func (a *CollectionAPI) Descriptions(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.DescriptionPage{}, e
	}
	d, e := r.SearchDescriptions(ctx, tenant, in)
	return d, apiError(e)
}
func (a *CollectionAPI) DescriptionRevision(ctx context.Context, tenant string) (int64, error) {
	r, ok := a.repo.(schemacatalog.DescriptionVersionReader)
	if !ok {
		return 0, collectionapi.ErrUnsupported
	}
	v, err := r.DescriptionRevision(ctx, tenant)
	return v, apiError(err)
}

func (a *CollectionAPI) SearchDescriptionTerms(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch, terms []string) (schemacatalog.DescriptionPage, error) {
	r, ok := a.repo.(schemacatalog.DescriptionTermReader)
	if !ok {
		return schemacatalog.DescriptionPage{}, collectionapi.ErrUnsupported
	}
	page, err := r.SearchDescriptionTerms(ctx, tenant, in, terms)
	return page, apiError(err)
}
func (a *CollectionAPI) PutDescription(ctx context.Context, tenant, id, actor string, in schemacatalog.DescriptionWrite) (schemacatalog.Description, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.Description{}, e
	}
	d := schemacatalog.Description{ID: id, Scope: in.Scope, Text: in.Text, Actor: actor}
	if d.Validate(tenant) != nil {
		return d, collectionapi.ErrInvalid
	}
	if in.Scope.Field != "" {
		_, e = a.repo.Lookup(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: in.Scope.Collections[0]}, 0, []string{in.Scope.Field})
		if e != nil {
			return d, apiError(e)
		}
	}
	if in.Scope.Relationship != "" {
		relation, err := r.GetRelation(ctx, tenant, in.Scope.Relationship)
		if err != nil {
			return d, apiError(err)
		}
		endpoints := map[string]bool{relation.Definition.Left.Collection: true, relation.Definition.Right.Collection: true}
		if len(endpoints) != len(in.Scope.Collections) {
			return d, collectionapi.ErrInvalid
		}
		for _, name := range in.Scope.Collections {
			if !endpoints[name] {
				return d, collectionapi.ErrInvalid
			}
		}
	}
	d, e = r.SaveDescription(ctx, tenant, in.ExpectedRevision, d)
	return d, apiError(e)
}
func (a *CollectionAPI) DeleteDescription(ctx context.Context, tenant, id, actor string, expected int64) (schemacatalog.Description, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.Description{}, e
	}
	d, e := r.GetDescription(ctx, tenant, id)
	if e != nil {
		return d, apiError(e)
	}
	if expected < 1 || d.Revision != expected {
		return d, collectionapi.ErrConflict
	}
	d.Deleted = true
	d.Text = ""
	d.Actor = actor
	d, e = r.SaveDescription(ctx, tenant, expected, d)
	return d, apiError(e)
}
func (a *CollectionAPI) Relation(ctx context.Context, tenant, id string) (schemacatalog.DeclaredRelation, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.DeclaredRelation{}, e
	}
	d, e := r.GetRelation(ctx, tenant, id)
	return d, apiError(e)
}

func (a *CollectionAPI) Relations(ctx context.Context, tenant string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.RelationPage{}, e
	}
	digests := []string{}
	if a.inferredPolicy != nil {
		digests = append(digests, a.inferredPolicy.Digest())
	}
	if a.compoundPolicy != nil {
		digests = append(digests, a.compoundPolicy.Digest())
	}
	digests = append(digests, schemacatalog.ConstructedInferredPolicyDigest())
	in.InferredPolicyDigest = nil
	in.InferredPolicyDigests = digests
	out, e := r.SearchRelations(ctx, tenant, in)
	return out, apiError(e)
}
func (a *CollectionAPI) PutRelation(ctx context.Context, tenant, id, actor string, in schemacatalog.RelationWrite) (schemacatalog.DeclaredRelation, error) {
	r, e := a.meaning()
	if e != nil {
		return schemacatalog.DeclaredRelation{}, e
	}
	d, e := r.SaveRelation(ctx, tenant, in.ExpectedRevision, schemacatalog.DeclaredRelation{ID: id, State: "draft", Definition: in.Definition, Actor: actor})
	return d, apiError(e)
}
func (a *CollectionAPI) relationCut(ctx context.Context, tenant string, d schemacatalog.RelationDefinition, leftAfter, rightAfter []collectionapi.After) (QueryCut, error) {
	refs := []ReadAfter{}
	for i, col := range []string{d.Left.Collection, d.Right.Collection} {
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: col}
		if e := a.known(ctx, c); e != nil {
			return QueryCut{}, e
		}
		after := leftAfter
		if i == 1 {
			after = rightAfter
		}
		if len(after) > 64 {
			return QueryCut{}, collectionapi.ErrInvalid
		}
		for _, v := range after {
			refs = append(refs, ReadAfter{Key: jsonprofile.RecordKey{Collection: c, RecordID: v.RecordID}, OperationID: v.OperationID})
		}
	}
	cut, e := a.captureExecution(ctx, tenant, []string{d.Left.Collection, d.Right.Collection}, refs, false)
	return cut, apiError(e)
}
func (a *CollectionAPI) relationGeneration(ctx context.Context, cut QueryCut, col string, revision int64, ids []string) (schemacatalog.Generation, error) {
	return a.loadGeneration(ctx, cut, col, revision, ids, true)
}

func (a *CollectionAPI) queryGeneration(ctx context.Context, cut QueryCut, col string, revision int64, ids []string) (schemacatalog.Generation, error) {
	return a.loadGeneration(ctx, cut, col, revision, ids, false)
}

func (a *CollectionAPI) loadGeneration(ctx context.Context, cut QueryCut, col string, revision int64, ids []string, exactSource bool) (schemacatalog.Generation, error) {
	// Tree plans can reference more fields than a single catalog lookup permits.
	// Keep repository calls bounded; every chunk must resolve the SAME immutable
	// generation and protected source. Any intervening publication discards all.
	if len(ids) > 32 {
		if revision < 1 || len(ids) > 256 {
			return schemacatalog.Generation{}, schemacatalog.ErrSearch
		}
		var result schemacatalog.Generation
		for start := 0; start < len(ids); start += 32 {
			end := start + 32
			if end > len(ids) {
				end = len(ids)
			}
			g, err := a.loadGeneration(ctx, cut, col, revision, ids[start:end], exactSource)
			if err != nil {
				return schemacatalog.Generation{}, err
			}
			if start == 0 {
				result = g
				result.Profile.Fields = append([]jsonprofile.Field{}, g.Profile.Fields...)
			} else {
				result.Profile.Fields = append(result.Profile.Fields, g.Profile.Fields...)
			}
		}
		return result, nil
	}
	source, e := cut.SchemaIdentity(col)
	if e != nil {
		return schemacatalog.Generation{}, e
	}
	g, e := a.repo.Lookup(ctx, source.Collection, revision, ids)
	if e != nil {
		return g, e
	}
	if g.Revision != revision {
		return g, schemacatalog.ErrConflict
	}
	if exactSource {
		return g, g.Require(source)
	}
	return g, requireQueryGeneration(g, source)
}
func pairIDs(d schemacatalog.RelationDefinition) (left, right []string) {
	for _, p := range d.Pairs {
		left = append(left, schemacatalog.KeyFields(p.Left, p.LeftTransform)...)
		right = append(right, schemacatalog.KeyFields(p.Right, p.RightTransform)...)
	}
	return
}

// Manual approval records user intent against complete published field contracts,
// not a measured overlap on the latest data snapshot. A concurrent append/rewrite
// must not prevent approval. Execution still rechecks these bindings and validates
// referenced contracts on a different source. Exact measurement continues to use
// relationGeneration, which requires matching source evidence.
func (a *CollectionAPI) declaredRelationBindings(ctx context.Context, cut QueryCut, d schemacatalog.RelationDefinition) ([]schemacatalog.RelationBinding, error) {
	li, ri := pairIDs(d)
	left, err := a.queryGeneration(ctx, cut, d.Left.Collection, d.Left.Generation, li)
	if err != nil {
		return nil, err
	}
	right, err := a.queryGeneration(ctx, cut, d.Right.Collection, d.Right.Generation, ri)
	if err != nil {
		return nil, err
	}
	return schemacatalog.BindRelation(d, left, right)
}

func (a *CollectionAPI) TransitionRelation(ctx context.Context, tenant, id, actor, action string, expected int64) (out schemacatalog.DeclaredRelation, resultErr error) {
	repo, e := a.meaning()
	if e != nil {
		return out, e
	}
	d, e := repo.GetRelation(ctx, tenant, id)
	if e != nil {
		return out, apiError(e)
	}
	if expected < 1 || d.Revision != expected {
		return out, collectionapi.ErrConflict
	}
	switch action {
	case "revoke":
		d.State = "revoked"
		d.Bindings = nil
		d.Inference = nil
	case "approve":
		if d.State != "draft" {
			return out, collectionapi.ErrConflict
		}
		cut, e := a.relationCut(ctx, tenant, d.Definition, nil, nil)
		if e != nil {
			return out, e
		}
		defer func() {
			resultErr = errors.Join(resultErr, a.release(cut))
			if resultErr != nil {
				out = schemacatalog.DeclaredRelation{}
			}
		}()
		d.Bindings, e = a.declaredRelationBindings(ctx, cut, d.Definition)
		if e != nil {
			return out, apiError(e)
		}
		d.State = "approved"
	default:
		return out, collectionapi.ErrInvalid
	}
	d.Actor = actor
	out, e = repo.SaveRelation(ctx, tenant, expected, d)
	return out, apiError(e)
}

// Approved bindings authorize semantics, not old snapshots. Re-resolve against
// both current protected cuts and discard results if authority changes in flight.
// The final authority read is the authorization linearization point: revocation
// after it cannot retract bytes already released. No database lock spans lake I/O.
func (a *CollectionAPI) executeRelation(ctx context.Context, c jsonprofile.Collection, in collectionapi.Query) (out collectionapi.Result, resultErr error) {
	if in.Generation < 1 || in.RightGeneration < 1 || in.RelationshipRevision < 1 || in.Plan.Collection != c.CollectionID {
		return out, collectionapi.ErrInvalid
	}
	repo, e := a.meaning()
	if e != nil {
		return out, e
	}
	d, e := repo.GetRelation(ctx, c.TenantID, in.Plan.Relation)
	if e != nil {
		return out, apiError(e)
	}
	if !schemacatalog.ExecutableRelationState(d.State) || d.Revision != in.RelationshipRevision {
		return out, collectionapi.ErrConflict
	}
	if d.Definition.Left.Collection != c.CollectionID {
		return out, collectionapi.ErrInvalid
	}
	if _, e = in.Plan.ReferencedFields(); e != nil {
		return out, collectionapi.ErrUnsupported
	}
	li, ri := pairIDs(d.Definition)
	for _, p := range in.Plan.Predicates {
		switch p.Side {
		case "left":
			li = append(li, p.Field)
		case "right":
			ri = append(ri, p.Field)
		default:
			return out, collectionapi.ErrUnsupported
		}
	}
	selected := &li
	if in.Plan.Output == "right" {
		selected = &ri
	} else if in.Plan.Output != "left" {
		return out, collectionapi.ErrUnsupported
	}
	*selected = append(*selected, in.Plan.GroupBy...)
	if in.Plan.SumField != "" {
		*selected = append(*selected, in.Plan.SumField)
	}
	unique := func(ids []string) []string {
		seen := map[string]bool{}
		out := []string{}
		for _, id := range ids {
			if !seen[id] {
				out = append(out, id)
				seen[id] = true
			}
		}
		return out
	}
	cut, e := a.relationCut(ctx, c.TenantID, d.Definition, in.After, in.RightAfter)
	if e != nil {
		return out, e
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.Result{}
		}
	}()
	left, e := a.queryGeneration(ctx, cut, d.Definition.Left.Collection, in.Generation, unique(li))
	if e != nil {
		return out, apiError(e)
	}
	right, e := a.queryGeneration(ctx, cut, d.Definition.Right.Collection, in.RightGeneration, unique(ri))
	if e != nil {
		return out, apiError(e)
	}
	if d.State == "approved" {
		e = schemacatalog.ValidateApproved(d, left, right)
	} else if d.State == schemacatalog.AutomaticInferredState {
		e = a.validateInferredRelation(ctx, c.TenantID, d, left, right)
	} else {
		e = schemacatalog.ValidateSystemVerified(d, left, right)
		if e == nil && d.State == schemacatalog.AutomaticVerifiedState {
			var validation collectionapi.RelationshipValidation
			validation, e = a.validationAtCut(ctx, cut, d.Definition, left, right)
			assessment := validation.Assessment
			if e == nil && (!validation.Complete || (!assessment.LeftToRight && !assessment.RightToLeft)) {
				e = schemacatalog.ErrConflict
			}
		}
	}
	if e != nil {
		return out, apiError(e)
	}
	rel := QueryRelation{Left: d.Definition.Left.Collection, Right: d.Definition.Right.Collection, KeyMode: d.Definition.KeyMode}
	for _, p := range d.Definition.Pairs {
		rel.Pairs = append(rel.Pairs, QueryPair{Left: p.Left, Right: p.Right, LeftTransform: p.LeftTransform, RightTransform: p.RightTransform})
	}
	leftSource, _ := cut.SchemaIdentity(rel.Left)
	rightSource, _ := cut.SchemaIdentity(rel.Right)
	catalog := QueryCatalog{Tenant: c.TenantID, Collections: map[string]QueryCollection{rel.Left: queryCollection(left, leftSource), rel.Right: queryCollection(right, rightSource)}, Relations: map[string]QueryRelation{d.ID: rel}}
	plan := in.Plan
	plan.Collection = ""
	result, e := a.queryExecutor().Execute(ctx, cut, catalog, plan, QueryLimits(in.Limits))
	if e != nil {
		return out, apiError(e)
	}
	current, e := repo.GetRelation(ctx, c.TenantID, d.ID)
	if e != nil {
		return out, apiError(e)
	}
	if current.Revision != d.Revision || !schemacatalog.ExecutableRelationState(current.State) {
		return out, collectionapi.ErrConflict
	}
	if e = a.checkInferredDeclaration(ctx, c.TenantID, current); e != nil {
		return out, apiError(e)
	}
	out = collectionapi.Result{Generation: left.Revision, Source: leftSource.Snapshot, RightGeneration: right.Revision, RightSource: rightSource.Snapshot, RelationshipRevision: d.Revision, Complete: result.Complete, Count: result.Count, Sum: result.Sum}
	for _, row := range result.Records {
		out.Records = append(out.Records, collectionapi.QueryRecord{ID: row.ID, Raw: row.Raw})
	}
	if len(result.Groups) > 0 {
		out.Groups, e = json.Marshal(result.Groups)
	}
	return out, e
}

var _ collectionapi.Meaning = (*CollectionAPI)(nil)
