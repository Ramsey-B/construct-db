package lakerecords

import (
	"context"
	"errors"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (a *CollectionAPI) Relationships(ctx context.Context, c jsonprofile.Collection, field string, in schemacatalog.RelationshipSearch) (out schemacatalog.RelationshipPage, resultErr error) {
	repo, ok := a.repo.(schemacatalog.RelationshipReader)
	if !ok {
		return out, collectionapi.ErrUnsupported
	}
	cut, err := a.capture(ctx, c, nil)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = schemacatalog.RelationshipPage{}
		}
	}()
	id, err := cut.SchemaIdentity(c.CollectionID)
	if err != nil {
		return out, apiError(err)
	}
	out, err = repo.Relationships(ctx, c, field, in)
	if err != nil {
		return out, apiError(err)
	}
	if out.Source != id.Snapshot {
		return out, collectionapi.ErrNotReady
	}
	return out, nil
}

func (a *CollectionAPI) CompoundSuggestions(ctx context.Context, c jsonprofile.Collection, d schemacatalog.RelationDefinition) (out schemacatalog.CompoundSuggestions, resultErr error) {
	repo, ok := a.repo.(schemacatalog.CompoundReader)
	if !ok {
		return out, collectionapi.ErrUnsupported
	}
	if d.Validate(c.TenantID) != nil || d.Left.Collection != c.CollectionID {
		return out, collectionapi.ErrInvalid
	}
	cut, err := a.relationCut(ctx, c.TenantID, d, nil, nil)
	if err != nil {
		return out, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, a.release(cut))
		if resultErr != nil {
			out = schemacatalog.CompoundSuggestions{}
		}
	}()
	li, ri := pairIDs(d)
	l, err := a.relationGeneration(ctx, cut, d.Left.Collection, d.Left.Generation, li)
	if err != nil {
		return out, apiError(err)
	}
	r, err := a.relationGeneration(ctx, cut, d.Right.Collection, d.Right.Generation, ri)
	if err != nil {
		return out, apiError(err)
	}
	if _, err = schemacatalog.BindRelation(d, l, r); err != nil {
		return out, apiError(err)
	}
	out, err = repo.CompoundSuggestions(ctx, c, d)
	if err != nil {
		return out, apiError(err)
	}
	if out.LeftSource != l.Profile.Source.Snapshot || out.RightSource != r.Profile.Source.Snapshot {
		return out, collectionapi.ErrConflict
	}
	return out, nil
}
