package lakerecords

import (
	"context"
	"jsonstorage/internal/schemacatalog"
)

// Inferred associations are not constraints: ordinary writes do not force a
// full relationship scan on every read. Recheck typed bindings and user authority
// at execution; retain the measurement's original source identities in metadata.
func (a *CollectionAPI) validateInferredRelation(ctx context.Context, tenant string, d schemacatalog.DeclaredRelation, left, right schemacatalog.Generation) error {
	if !a.activeInference(d.Inference) {
		return schemacatalog.ErrConflict
	}
	if err := schemacatalog.ValidateSystemVerified(d, left, right); err != nil {
		return err
	}
	return a.checkInferredDeclaration(ctx, tenant, d)
}

func (a *CollectionAPI) activeInference(in *schemacatalog.InferredSupport) bool {
	if in == nil || !in.Valid() {
		return false
	}
	if in.Version == schemacatalog.CompoundInferredRelationshipVersion {
		return a.compoundPolicy != nil && in.PolicyDigest == a.compoundPolicy.Digest()
	}
	if in.Version == schemacatalog.ConstructedInferredRelationshipVersion {
		return in.Policy == schemacatalog.ConstructedInferredPolicyID && in.PolicyDigest == schemacatalog.ConstructedInferredPolicyDigest()
	}
	return a.inferredPolicy != nil && in.PolicyDigest == a.inferredPolicy.Digest()
}

func (a *CollectionAPI) checkInferredDeclaration(ctx context.Context, tenant string, d schemacatalog.DeclaredRelation) error {
	if d.State != schemacatalog.AutomaticInferredState {
		return nil
	}
	if !a.activeInference(d.Inference) {
		return schemacatalog.ErrConflict
	}
	if d.Inference.Version == schemacatalog.FrequencyInferredRelationshipVersion || d.Inference.Version == schemacatalog.DirectInferredRelationshipVersion || d.Inference.Version == schemacatalog.ScopedDirectInferredRelationshipVersion || d.Inference.Version == schemacatalog.SketchInferredRelationshipVersion {
		current := schemacatalog.AssessIdentityContext(a.automaticScopes, tenant, d.Definition, d.Bindings)
		prior := d.Inference.Features.IdentityContext
		if current.Status == "conflict" || prior != nil && prior.Status == "compatible" && current.Status != "compatible" {
			return schemacatalog.ErrConflict
		}
	}
	fence, ok := a.repo.(schemacatalog.DeclarationFence)
	if !ok {
		return schemacatalog.ErrNotReady
	}
	yes, err := fence.HasDeclaration(ctx, tenant, d.Definition.Left.Collection, d.Definition.Right.Collection)
	if err != nil {
		return err
	}
	if yes {
		return schemacatalog.ErrConflict
	}
	return nil
}
