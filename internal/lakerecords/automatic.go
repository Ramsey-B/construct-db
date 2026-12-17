package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"time"
)

func (a *CollectionAPI) ExecuteAutomatic(ctx context.Context, c jsonprofile.Collection, in collectionapi.AutomaticQuery) (out collectionapi.AutomaticResult, resultErr error) {
	d := in.Definition
	if d.Validate(c.TenantID) != nil || d.Left.Collection != c.CollectionID || in.Plan.Collection != c.CollectionID || in.Plan.Relation != "" {
		return out, collectionapi.ErrInvalid
	}
	if len(a.automaticScopes) == 0 {
		return out, collectionapi.ErrUnsupported
	}
	fences, ok := a.repo.(schemacatalog.DeclarationFence)
	if !ok {
		return out, collectionapi.ErrUnsupported
	}
	checkFence := func() error {
		yes, e := fences.HasDeclaration(ctx, c.TenantID, d.Left.Collection, d.Right.Collection)
		if e != nil {
			return apiError(e)
		}
		if yes {
			return collectionapi.ErrConflict
		}
		return nil
	}
	if e := checkFence(); e != nil {
		return out, e
	}
	if _, e := in.Plan.ReferencedFields(); e != nil {
		return out, collectionapi.ErrUnsupported
	}
	li, ri := pairIDs(d)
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
				seen[id] = true
				out = append(out, id)
			}
		}
		return out
	}
	cut, e := a.relationCut(ctx, c.TenantID, d, in.After, in.RightAfter)
	if e != nil {
		return out, e
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = collectionapi.AutomaticResult{}
		}
	}()
	left, e := a.relationGeneration(ctx, cut, d.Left.Collection, d.Left.Generation, unique(li))
	if e != nil {
		return out, apiError(e)
	}
	right, e := a.relationGeneration(ctx, cut, d.Right.Collection, d.Right.Generation, unique(ri))
	if e != nil {
		return out, apiError(e)
	}
	bindings, e := schemacatalog.BindRelation(d, left, right)
	if e != nil {
		return out, apiError(e)
	}
	scope, e := schemacatalog.MatchIdentityScope(a.automaticScopes, c.TenantID, d, bindings)
	if e != nil {
		return out, apiError(e)
	}
	rel := QueryRelation{Left: d.Left.Collection, Right: d.Right.Collection, KeyMode: d.KeyMode, Pairs: []QueryPair{{Left: d.Pairs[0].Left, Right: d.Pairs[0].Right}}}
	cat := QueryCatalog{Tenant: c.TenantID, Collections: map[string]QueryCollection{rel.Left: {Fields: inferredQueryFields(left)}, rel.Right: {Fields: inferredQueryFields(right)}}, Relations: map[string]QueryRelation{"candidate": rel}}
	plan := in.Plan
	plan.Collection = ""
	plan.Relation = "candidate"
	// Reject invalid plans before paying for a cold full-collection validation.
	if _, e = compileLakeQuery(cut, cat, plan, QueryLimits(in.Limits)); e != nil {
		return out, apiError(e)
	}
	validation, e := a.validationAtCut(ctx, cut, d, left, right)
	if e != nil {
		return out, e
	}
	// Output may select either side; authority remains left -> unique right.
	if !validation.Assessment.LeftToRight {
		return out, collectionapi.ErrConflict
	}
	result, e := a.queryExecutor().Execute(ctx, cut, cat, plan, QueryLimits(in.Limits))
	if e != nil {
		return out, apiError(e)
	}
	// Final authority linearization point. Durable pair fences prevent ABA by
	// declaration creation/revocation/edit while execution was in flight.
	if e = checkFence(); e != nil {
		return out, e
	}
	out = collectionapi.AutomaticResult{Scope: scope, Policy: "host_identity_scope_exact_reference_v1", Validation: validation, Result: collectionapi.Result{Generation: left.Revision, RightGeneration: right.Revision, Source: left.Profile.Source.Snapshot, RightSource: right.Profile.Source.Snapshot, Complete: result.Complete, Count: result.Count, Sum: result.Sum}}
	if d.KeyMode == schemacatalog.ElementTupleV1 {
		out.Policy = "host_identity_scope_exact_membership_reference_v1"
	}
	for _, row := range result.Records {
		out.Result.Records = append(out.Result.Records, collectionapi.QueryRecord{ID: row.ID, Raw: row.Raw})
	}
	if len(result.Groups) > 0 {
		out.Result.Groups, e = json.Marshal(result.Groups)
	}
	if e == nil {
		a.validationWork.Observe(c.TenantID, d, time.Now())
	}
	return out, e
}

var _ collectionapi.AutomaticExecutor = (*CollectionAPI)(nil)
