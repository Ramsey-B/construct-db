package lakerecords

import (
	"context"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/schemacatalog"
)

type policyBackfillRepository struct {
	decidedRelationshipRepository
	collections []schemacatalog.CollectionEntry
	specs       []backgroundwork.JobSpec
}

func (r *policyBackfillRepository) Collections(_ context.Context, _ string, search schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
	page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
	for _, entry := range r.collections {
		if entry.Collection <= search.AfterCollection {
			continue
		}
		if len(page.Collections) == search.Limit {
			page.NextCollection = page.Collections[len(page.Collections)-1].Collection
			break
		}
		page.Collections = append(page.Collections, entry)
	}
	return page, nil
}

func (r *policyBackfillRepository) Enqueue(_ context.Context, spec backgroundwork.JobSpec, _ int, _ time.Time) (backgroundwork.EnqueueResult, error) {
	r.specs = append(r.specs, spec)
	return backgroundwork.EnqueueResult{Created: true}, nil
}

func TestRelationshipPolicyBackfillIsDurablePagedAndPolicyBound(t *testing.T) {
	repo := &policyBackfillRepository{}
	for i := 0; i < 101; i++ {
		repo.collections = append(repo.collections, schemacatalog.CollectionEntry{Collection: fmt.Sprintf("c%03d", i), Generation: int64(i + 1)})
	}
	policy := schemacatalog.DefaultInferredPolicy()
	api := &CollectionAPI{repo: repo, inferredPolicy: &policy}
	if err := api.ScheduleRelationshipPolicyBackfill(context.Background(), "tenant"); err != nil {
		t.Fatal(err)
	}
	if len(repo.specs) != 1 || repo.specs[0].Kind != relationshipPolicyBackfillKind || repo.specs[0].PolicyRevision != api.relationshipPolicyRevision() {
		t.Fatal("policy backfill was not durably enrolled", repo.specs)
	}
	claim := backgroundwork.Claim{Spec: repo.specs[0]}
	repo.specs = nil
	handler := relationshipPolicyBackfillHandler{api: api, queue: repo}
	first, usage, err := handler.Step(context.Background(), claim, backgroundwork.Budget{})
	if err != nil || first.Outcome != backgroundwork.OutcomeCheckpoint || first.CheckpointRef != "c099" || usage.MetadataReads != 1 || len(repo.specs) != 100 {
		t.Fatal("first bounded page", first, usage, len(repo.specs), err)
	}
	for i, spec := range repo.specs {
		if spec.Kind != relationshipCandidateKind || spec.PolicyRevision != api.relationshipPolicyRevision() || spec.Target != fmt.Sprintf("c%03d", i) || claimInput(backgroundwork.Claim{Spec: spec}, "fingerprint") != fmt.Sprintf("policy-backfill:%d", i+1) {
			t.Fatal("invalid policy-bound seed", i, spec)
		}
	}
	claim.CheckpointRef = first.CheckpointRef
	repo.specs = nil
	second, _, err := handler.Step(context.Background(), claim, backgroundwork.Budget{})
	if err != nil || second.Outcome != backgroundwork.OutcomeComplete || len(repo.specs) != 1 || repo.specs[0].Target != "c100" {
		t.Fatal("final bounded page", second, len(repo.specs), err)
	}

	old := claim
	old.Spec.PolicyRevision = "retired-policy"
	repo.specs = nil
	result, _, err := handler.Step(context.Background(), old, backgroundwork.Budget{})
	if err != nil || result.Outcome != backgroundwork.OutcomeComplete || len(result.ResultRefs) != 1 || result.ResultRefs[0] != "superseded" || len(repo.specs) != 0 {
		t.Fatal("retired policy backfill was not fenced", result, err)
	}
}
