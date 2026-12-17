package schemacatalog

import (
	"crypto/sha256"
	"encoding/hex"
)

const ConstructedInferredRelationshipVersion = "semantic-construction-v1"
const ConstructedInferredPolicyID = "semantic-construction"

func ConstructedInferredPolicyDigest() string {
	sum := sha256.Sum256([]byte(ConstructedInferredRelationshipVersion))
	return hex.EncodeToString(sum[:])
}

// BuildConstructedInferredSupport records why a semantic proposal became
// executable. Model confidence is only one bounded feature; typed binding,
// current exact evidence and the strict reference policy are prerequisites.
func BuildConstructedInferredSupport(tenant string, in AutomaticRelationshipEvidence) (*InferredSupport, error) {
	if in.Kind != AutomaticConstructed || in.Exploration == nil || !in.Exploration.Valid() || in.Measurement == nil ||
		AssessAutomaticRelationship(tenant, in).Outcome != AutomaticUse || !in.Exact.Valid() {
		return nil, ErrField
	}
	distinct := float64(in.Exact.MatchedDistinctKeys) / 8
	if distinct > 1 {
		distinct = 1
	}
	return &InferredSupport{
		Policy: ConstructedInferredPolicyID, PolicyDigest: ConstructedInferredPolicyDigest(),
		Version: ConstructedInferredRelationshipVersion, Score: in.Exploration.Confidence, MinimumScore: 0.8,
		Features: InferredFeatures{
			Version: ConstructedInferredRelationshipVersion, Values: [4]float64{1, 1, distinct, in.Exploration.Confidence},
			KeyType: "constructed", MatchedKeys: in.Exact.MatchedDistinctKeys,
		},
		Measurement: *in.Measurement, Meaning: "statistical_association_not_identity_guarantee",
	}, nil
}
