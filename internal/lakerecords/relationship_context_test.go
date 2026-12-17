package lakerecords

import (
	"context"
	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"testing"
)

type contextFixtureRepo struct {
	schemacatalog.Catalog
	generation int64
	seen       *schemacatalog.RelationshipContextCursor
	calls      int
}

func (r *contextFixtureRepo) Header(context.Context, jsonprofile.Collection) (schemacatalog.Generation, error) {
	return schemacatalog.Generation{Revision: r.generation}, nil
}
func (r *contextFixtureRepo) ContextRelationships(_ context.Context, _ jsonprofile.Collection, _ string, in schemacatalog.RelationshipContextSearch) (schemacatalog.RelationshipContextPage, error) {
	r.calls++
	r.seen = in.After
	if in.After == nil {
		return schemacatalog.RelationshipContextPage{Next: &schemacatalog.RelationshipContextCursor{Catalog: 10, Field: "f"}}, nil
	}
	return schemacatalog.RelationshipContextPage{}, nil
}
func TestRelationshipContextWorkerCheckpointAndBudget(t *testing.T) {
	repo := &contextFixtureRepo{generation: 1}
	h := relationshipContextHandler{api: &CollectionAPI{repo: repo}}
	c := backgroundwork.Claim{Spec: backgroundwork.JobSpec{Tenant: "t", Target: "f", Inputs: []backgroundwork.Revision{{Name: "collection", Value: "c"}, {Name: "field", Value: "f"}}}}
	b := backgroundwork.Budget{MetadataReads: 32, OutputBytes: 64 << 10}
	r, u, e := h.Step(context.Background(), c, b)
	if e != nil || r.Outcome != backgroundwork.OutcomeCheckpoint || r.Validate() != nil || u.MetadataReads != 2 {
		t.Fatal(r, u, e)
	}
	c.CheckpointRef = r.CheckpointRef
	r, _, e = h.Step(context.Background(), c, b)
	if e != nil || r.Outcome != backgroundwork.OutcomeComplete || repo.seen == nil || repo.seen.Catalog != 10 {
		t.Fatal(r, e)
	}
	repo.generation = 2
	r, _, e = h.Step(context.Background(), c, b)
	if e != nil || r.Outcome != backgroundwork.OutcomeCheckpoint || repo.seen != nil {
		t.Fatal("new generation must restart cursor", r, e)
	}
	before := repo.calls
	if _, _, e = h.Step(context.Background(), c, backgroundwork.Budget{}); e != backgroundwork.ErrBudgetExceeded || repo.calls != before {
		t.Fatal("budget not enforced", e)
	}
	c.CheckpointRef = "bad"
	if _, _, e = h.Step(context.Background(), c, b); e != backgroundwork.ErrInvalidClaim {
		t.Fatal("bad checkpoint", e)
	}
}
