package lakerecords

import (
	"context"
	"errors"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Demand-driven warmup: one recently successful host-authorized mapping
// per five-second pause, at most one scan active and twenty seconds per attempt.
// No ticker backlog, all-pairs discovery, new service, or persistent approval.
// This reader is separate from foreground execution AND automatic inference.
func (a *CollectionAPI) runValidationWarmup(ctx context.Context, onError func(error)) (resultErr error) {
	if len(a.automaticScopes) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}
	if _, ok := a.repo.(schemacatalog.ValidationCache); !ok {
		<-ctx.Done()
		return ctx.Err()
	}
	r, err := a.newBackgroundReader()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	worker := *a
	worker.reader = r
	for {
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		interest, ok := a.validationWork.Next(time.Now())
		if !ok {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := worker.warmValidation(attempt, interest)
		cancel()
		// Drift, ongoing inference and explicit overrides are ordinary skips.
		if err != nil && !errors.Is(err, collectionapi.ErrConflict) && !errors.Is(err, collectionapi.ErrNotReady) && !errors.Is(err, collectionapi.ErrUnsupported) && !errors.Is(err, collectionapi.ErrMissing) && onError != nil && ctx.Err() == nil {
			onError(err)
		}
	}
}

func (a *CollectionAPI) warmValidation(ctx context.Context, interest schemacatalog.ValidationInterest) error {
	d := interest.Definition
	fence, ok := a.repo.(schemacatalog.DeclarationFence)
	if !ok {
		return collectionapi.ErrUnsupported
	}
	blocked, err := fence.HasDeclaration(ctx, interest.Tenant, d.Left.Collection, d.Right.Collection)
	if err != nil {
		return err
	}
	if blocked {
		return collectionapi.ErrConflict
	}
	left, err := a.repo.Header(ctx, jsonprofile.Collection{TenantID: interest.Tenant, CollectionID: d.Left.Collection})
	if err != nil {
		return apiError(err)
	}
	right, err := a.repo.Header(ctx, jsonprofile.Collection{TenantID: interest.Tenant, CollectionID: d.Right.Collection})
	if err != nil {
		return apiError(err)
	}
	d.Left.Generation, d.Right.Generation = left.Revision, right.Revision
	c := jsonprofile.Collection{TenantID: interest.Tenant, CollectionID: d.Left.Collection}
	// Re-resolve current bindings before any scan. Saved field IDs are not a
	// grant if their types/path/scope changed since the foreground question.
	li, ri := pairIDs(d)
	left, err = a.repo.Lookup(ctx, c, d.Left.Generation, li)
	if err != nil {
		return apiError(err)
	}
	right, err = a.repo.Lookup(ctx, jsonprofile.Collection{TenantID: interest.Tenant, CollectionID: d.Right.Collection}, d.Right.Generation, ri)
	if err != nil {
		return apiError(err)
	}
	bindings, err := schemacatalog.BindRelation(d, left, right)
	if err != nil {
		return apiError(err)
	}
	if _, err = schemacatalog.MatchIdentityScope(a.automaticScopes, c.TenantID, d, bindings); err != nil {
		return apiError(err)
	}
	// This endpoint captures fresh protected cuts and requires both current
	// schema identities to match. A concurrent publication causes refusal, not
	// evidence tagged with the wrong source. Evidence never carries authority.
	_, err = a.ValidateRelationship(ctx, c, collectionapi.RelationshipValidationRequest{Definition: d})
	return err
}
