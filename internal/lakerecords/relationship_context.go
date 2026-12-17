package lakerecords

import (
	"context"
	"encoding/json"
	"errors"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const relationshipContextKind = "relationship_context"

type relationshipContextHandler struct{ api *CollectionAPI }

func (relationshipContextHandler) Kind() string    { return relationshipContextKind }
func (relationshipContextHandler) Version() uint32 { return 1 }

type relationshipContextCheckpoint struct {
	Generation int64                                    `json:"generation"`
	After      *schemacatalog.RelationshipContextCursor `json:"after"`
}

func (h relationshipContextHandler) Step(ctx context.Context, claim backgroundwork.Claim, budget backgroundwork.Budget) (backgroundwork.StepResult, backgroundwork.Usage, error) {
	usage := backgroundwork.Usage{}
	if budget.MetadataReads < 16 || budget.OutputBytes < 32<<10 {
		return backgroundwork.StepResult{}, usage, backgroundwork.ErrBudgetExceeded
	}
	repo, ok := h.api.repo.(interface {
		schemacatalog.Reader
		schemacatalog.RelationshipContextReader
	})
	if !ok {
		return backgroundwork.StepResult{}, usage, collectionapi.ErrUnsupported
	}
	c := jsonprofile.Collection{TenantID: claim.Spec.Tenant, CollectionID: claimInput(claim, "collection")}
	field := claimInput(claim, "field")
	if c.Validate() != nil || field == "" || field != claim.Spec.Target {
		return backgroundwork.StepResult{}, usage, backgroundwork.ErrInvalidSpec
	}
	g, err := repo.Header(ctx, c)
	usage.MetadataReads++
	if errors.Is(err, schemacatalog.ErrNotFound) {
		return backgroundwork.Complete("superseded"), usage, nil
	}
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	var checkpoint relationshipContextCheckpoint
	if claim.CheckpointRef != "" && (json.Unmarshal([]byte(claim.CheckpointRef), &checkpoint) != nil || checkpoint.Generation < 1) {
		return backgroundwork.StepResult{}, usage, backgroundwork.ErrInvalidClaim
	}
	if checkpoint.Generation != g.Revision {
		checkpoint = relationshipContextCheckpoint{Generation: g.Revision}
	}
	page, err := repo.ContextRelationships(ctx, c, field, schemacatalog.RelationshipContextSearch{Generation: g.Revision, Limit: 4, After: checkpoint.After})
	usage.MetadataReads++
	if errors.Is(err, schemacatalog.ErrField) {
		return backgroundwork.Complete("field_removed"), usage, nil
	}
	if err != nil {
		return backgroundwork.StepResult{}, usage, err
	}
	for _, candidate := range page.Candidates {
		record, e := automaticCandidate(c.TenantID, candidate)
		if e != nil {
			continue
		}
		// A name-only hypothesis must not leapfrog observed value matches. The
		// public trusted explorer port keeps its separate host-request priority.
		_, e = h.api.scheduleAutomaticRelationship(ctx, c.TenantID, record.InputRevision, record.Evidence, 0)
		usage.MetadataReads += 2
		if e != nil {
			return backgroundwork.StepResult{}, usage, e
		}
	}
	if page.Next != nil {
		checkpoint.After = page.Next
		raw, e := json.Marshal(checkpoint)
		if e != nil || len(raw) > 2048 {
			return backgroundwork.StepResult{}, usage, backgroundwork.ErrInvalidResult
		}
		usage.OutputBytes = int64(len(raw))
		return backgroundwork.Checkpoint(string(raw), 0), usage, nil
	}
	return backgroundwork.Complete("context_candidates_measured_separately"), usage, nil
}
