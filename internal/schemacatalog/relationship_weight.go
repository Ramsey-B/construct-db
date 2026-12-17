package schemacatalog

import "jsonstorage/internal/jsonprofile"

// RelationshipWeight ranks statistical proposals, not authority or the
// probability that a relationship has the intended business meaning. The
// version freezes the formula; changes require new tests and a new version.
// Approved declarations are a separate source of intent, never assigned a
// fabricated statistical score. They still require current binding validation.
type RelationshipWeight struct {
	Algorithm   string  `json:"algorithm"`
	Score       float64 `json:"score"`
	Containment float64 `json:"containment_factor"`
	Support     float64 `json:"distinct_support_factor"`
	Sampling    float64 `json:"sampling_factor"`
}

const RelationshipWeightVersion = "containment-distinct-support-v1"

// WeightDiscovery uses observed DISTINCT support in the common hash domain,
// not occurrences or an extrapolated number of matches. Repeating a status a
// million times adds no evidence. A valid small foreign-key population may be
// contained in a much larger reference population, so use the larger directional
// containment, not Jaccard or a requirement for high containment BOTH ways.
//
// score = max(M/L, M/R) * M/(M+16) * (0.75 if sampled, otherwise 1).
// The 16-value shrinkage and 0.75 sampling discount are explicit heuristic
// constants, NOT a calibrated probability or confidence bound. Observed sample
// support deliberately saturates: giant cardinality estimates cannot manufacture
// certainty. This does not measure uniqueness, join fanout, account scope or
// current-data freshness; those remain separate validation obligations.
func WeightDiscovery(o Overlap) (RelationshipWeight, error) {
	w := RelationshipWeight{Algorithm: RelationshipWeightVersion, Sampling: 1}
	if o.Algorithm != "kmv-sha256-64-common-cutoff-v1" ||
		o.LeftDistinct < 0 || o.RightDistinct < 0 || o.Matched < 0 ||
		o.LeftDistinct > jsonprofile.DiscoveryCapacity || o.RightDistinct > jsonprofile.DiscoveryCapacity ||
		o.Matched > o.LeftDistinct || o.Matched > o.RightDistinct {
		return w, ErrField
	}
	if o.Sampled {
		w.Sampling = 0.75
	}
	if o.Matched == 0 {
		return w, nil
	}
	// Recompute from validated integer counts rather than trusting floating
	// point estimates supplied by another adapter (including NaN/Infinity).
	w.Containment = float64(o.Matched) / float64(min(o.LeftDistinct, o.RightDistinct))
	w.Support = float64(o.Matched) / (float64(o.Matched) + 16)
	w.Score = w.Containment * w.Support * w.Sampling
	return w, nil
}

// PreferRelationship is a deterministic order within the retrieved candidate
// set, not a global top-k guarantee. Retrieval truncation remains explicit.
func PreferRelationship(a, b RelationshipCandidate) bool {
	if a.Weight.Score != b.Weight.Score {
		return a.Weight.Score > b.Weight.Score
	}
	if a.Right.Collection != b.Right.Collection {
		return a.Right.Collection < b.Right.Collection
	}
	return a.Right.FieldID < b.Right.FieldID
}
