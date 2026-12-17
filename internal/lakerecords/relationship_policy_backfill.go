package lakerecords

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

const relationshipPolicyBackfillPage = 100

// ScheduleRelationshipPolicyBackfill enrolls an existing published catalog in
// the current inferred-policy revision. It only creates one durable paged job;
// startup and foreground ingestion never walk the catalog synchronously.
func (a *CollectionAPI) ScheduleRelationshipPolicyBackfill(ctx context.Context, tenant string) error {
	if a == nil || a.inferredPolicy == nil {
		return nil
	}
	queue, ok := a.repo.(backgroundwork.Queue)
	if !ok {
		return collectionapi.ErrUnsupported
	}
	spec := backgroundwork.JobSpec{
		Tenant: tenant, Kind: relationshipPolicyBackfillKind, HandlerVersion: 1,
		SchedulingGroup: "relationship-policy", ServiceWeight: 1,
		Target: "published-catalog", PolicyRevision: a.relationshipPolicyRevision(),
		Inputs:   []backgroundwork.Revision{{Name: "catalog", Value: "published_schemas_only"}},
		Required: backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 1, OutputBytes: 256 << 10},
	}
	_, err := queue.Enqueue(ctx, spec, 1, time.Now())
	return err
}

func (h relationshipPolicyBackfillHandler) Step(ctx context.Context, claim backgroundwork.Claim, _ backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{}
	if h.api.inferredPolicy == nil || claim.Spec.PolicyRevision != h.api.relationshipPolicyRevision() {
		return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{"superseded"}}, usage, nil
	}
	reader, ok := h.api.repo.(schemacatalog.CollectionReader)
	if !ok {
		return backgroundwork.StepResult{}, usage, collectionapi.ErrUnsupported
	}
	page, err := reader.Collections(ctx, claim.Spec.Tenant, schemacatalog.CollectionSearch{AfterCollection: claim.CheckpointRef, Limit: relationshipPolicyBackfillPage})
	usage.MetadataReads++
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	for _, entry := range page.Collections {
		spec := backgroundwork.JobSpec{
			Tenant: claim.Spec.Tenant, Kind: relationshipCandidateKind, HandlerVersion: 1,
			SchedulingGroup: entry.Collection, ServiceWeight: 4,
			Target: entry.Collection, PolicyRevision: h.api.relationshipPolicyRevision(),
			Inputs:   []backgroundwork.Revision{{Name: "fingerprint", Value: fmt.Sprintf("policy-backfill:%d", entry.Generation)}},
			Required: backgroundwork.Budget{WallTime: 20 * time.Second, MetadataReads: 128, OutputBytes: 256 << 10},
		}
		if _, err = h.queue.Enqueue(ctx, spec, 0, time.Now()); err != nil {
			return backgroundwork.StepResult{}, usage, err
		}
		raw, _ := json.Marshal(spec)
		usage.OutputBytes += int64(len(raw))
	}
	if page.NextCollection != "" {
		return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeCheckpoint, CheckpointRef: page.NextCollection}, usage, nil
	}
	return backgroundwork.StepResult{Outcome: backgroundwork.OutcomeComplete, ResultRefs: []string{"catalog_enrolled"}}, usage, nil
}
