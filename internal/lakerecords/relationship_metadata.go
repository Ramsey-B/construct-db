package lakerecords

import (
	"context"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Metadata counts describe immutable source identities. If they fully determine
// this measurement, no file is read and no file lifetime needs pinning. Fresh
// catalog observations still have to match BOTH profile sources. This is not a
// TTL cache, sampled estimate, receipt check or authority to scan an unpinned cut.
func (a *CollectionAPI) validateRelationshipMetadata(ctx context.Context, tenant string, d schemacatalog.RelationDefinition) (collectionapi.RelationshipValidation, bool, error) {
	var empty collectionapi.RelationshipValidation
	if len(d.Pairs) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
		return empty, false, nil
	}
	li, ri := pairIDs(d)
	left, err := a.repo.Lookup(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: d.Left.Collection}, d.Left.Generation, li)
	if err != nil {
		return empty, true, apiError(err)
	}
	right, err := a.repo.Lookup(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: d.Right.Collection}, d.Right.Generation, ri)
	if err != nil {
		return empty, true, apiError(err)
	}
	if left.Revision != d.Left.Generation || right.Revision != d.Right.Generation {
		return empty, true, apiError(schemacatalog.ErrConflict)
	}
	evidence, exact := schemacatalog.ExactRelationshipFromDomains(d, left, right)
	if !exact {
		return empty, false, nil
	}
	for _, name := range []string{d.Left.Collection, d.Right.Collection} {
		if err := a.known(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: name}); err != nil {
			return empty, true, err
		}
	}
	endObserve := queryPhase(ctx, "relationship_observe", -1)
	var sources [2]jsonprofile.Source
	if batch, ok := ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch); ok && batch.api == a {
		job, _ := ctx.Value(relationshipClaimKey{}).(string)
		sources, err = batch.observe(ctx, job, tenant, d)
	} else {
		sources, err = a.reader.observeRelationshipSources(ctx, tenant, d.Left.Collection, d.Right.Collection)
	}
	endObserve()
	if err != nil {
		return empty, true, apiError(err)
	}
	if err = left.Require(sources[0]); err == nil {
		err = right.Require(sources[1])
	}
	if err != nil {
		return empty, true, apiError(err)
	}
	out, err := a.validationWithMeasure(ctx, tenant, d, left, right, func() (schemacatalog.ExactRelationshipEvidence, error) {
		queryPhase(ctx, "relationship_exact_domain", -1)()
		return evidence, nil
	})
	return out, true, err
}

// Return identities only, never a QueryCut. No caller can execute or retain these
// observations as though they carried durable protection. As with Capture, the
// vector is not a cross-collection transaction.
func (r *QueryReader) observeRelationshipSources(ctx context.Context, tenant, left, right string) ([2]jsonprofile.Source, error) {
	var empty [2]jsonprofile.Source
	if left == right {
		return empty, ErrQueryCut
	}
	for _, name := range []string{left, right} {
		if (jsonprofile.Collection{TenantID: tenant, CollectionID: name}).Validate() != nil {
			return empty, ErrQueryCut
		}
	}
	if err := r.lifetime.enter(); err != nil {
		return empty, err
	}
	defer r.lifetime.active.Done()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	observed := QueryCut{tenant: tenant, tables: map[string]TableSnapshot{}}
	if err := r.loadCutSnapshots(ctx, &observed, []string{left, right}); err != nil {
		return empty, err
	}
	return [2]jsonprofile.Source{
		schemaSnapshotIdentity(jsonprofile.Collection{TenantID: tenant, CollectionID: left}, observed.tables[left]),
		schemaSnapshotIdentity(jsonprofile.Collection{TenantID: tenant, CollectionID: right}, observed.tables[right]),
	}, nil
}
