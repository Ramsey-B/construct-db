package schemacatalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
)

// CompoundRefinementPolicyVersion is intentionally independent of the
// single-field frequency policy. Marginal overlap nominates an extension; only
// exact, same-cut tuple evidence can pass this policy.
const CompoundRefinementPolicyVersion = CompoundInferredRelationshipVersion

type CompoundRefinementPolicy struct {
	ID                   string  `json:"id"`
	Version              string  `json:"version"`
	MinimumDistinct      int64   `json:"minimum_distinct"`
	MinimumReduction     float64 `json:"minimum_reduction"`
	RequireBidirectional bool    `json:"require_bidirectional"`
}

func DefaultCompoundRefinementPolicy() CompoundRefinementPolicy {
	return CompoundRefinementPolicy{
		ID: "compound-refinement", Version: CompoundRefinementPolicyVersion,
		MinimumDistinct: 8, MinimumReduction: 0.25, RequireBidirectional: true,
	}
}

func (p CompoundRefinementPolicy) Validate() error {
	if !ValidMeaningID(p.ID) || p.Version != CompoundRefinementPolicyVersion || p.MinimumDistinct < 8 || !unit(p.MinimumReduction) || p.MinimumReduction == 0 || !p.RequireBidirectional {
		return ErrSearch
	}
	return nil
}

func (p CompoundRefinementPolicy) Digest() string {
	b, _ := json.Marshal(p)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// CompoundRefinementEvidence binds a child tuple to the exact evidence and
// source vector of the executable one-field relationship that caused it to be
// explored. It is structural evidence, never a claim of business identity.
type CompoundRefinementEvidence struct {
	Version             string                    `json:"version"`
	ParentRelationship  string                    `json:"parent_relationship"`
	SuggestionAlgorithm string                    `json:"suggestion_algorithm"`
	BaseDefinition      RelationDefinition        `json:"base_definition"`
	BaseExact           ExactRelationshipEvidence `json:"base_exact"`
	BaseMeasurement     RelationshipMeasurement   `json:"base_measurement"`
	Comparison          RefinementComparison      `json:"comparison"`
}

func sameEndpoint(a, b RelationEndpoint) bool {
	return a.Collection == b.Collection && a.Generation == b.Generation
}

func pairEqual(a, b RelationPair) bool {
	if a.Left != b.Left || a.Right != b.Right || a.Type != b.Type {
		return false
	}
	ab, _ := json.Marshal(a.LeftTransform)
	bb, _ := json.Marshal(b.LeftTransform)
	if string(ab) != string(bb) {
		return false
	}
	ab, _ = json.Marshal(a.RightTransform)
	bb, _ = json.Marshal(b.RightTransform)
	return string(ab) == string(bb)
}

func strictExtension(base, next RelationDefinition) bool {
	if !sameEndpoint(base.Left, next.Left) || !sameEndpoint(base.Right, next.Right) || base.KeyMode != next.KeyMode || len(base.Pairs) < 1 || len(next.Pairs) <= len(base.Pairs) || len(next.Pairs) > 4 {
		return false
	}
	for _, want := range base.Pairs {
		found := false
		for _, got := range next.Pairs {
			found = found || pairEqual(want, got)
		}
		if !found {
			return false
		}
	}
	return true
}

func reduction(old, next int64) float64 {
	if old <= 1 || next < 0 || next >= old {
		return 0
	}
	return 1 - float64(next)/float64(old)
}

func exactMeasurement(m RelationshipMeasurement, e ExactRelationshipEvidence) bool {
	return m.Version == "relationship-measurement-v2" && m.Status == "exact" && m.Method == e.Algorithm && m.LeftSource != "" && m.RightSource != ""
}

// Assess recomputes the refinement comparison. Persisted comparison fields are
// audit output, not trusted policy input.
func (p CompoundRefinementPolicy) Assess(tenant string, in AutomaticRelationshipEvidence) (AutomaticRelationshipDecision, *InferredSupport) {
	deny := func(reason string) (AutomaticRelationshipDecision, *InferredSupport) {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{reason}}, nil
	}
	if p.Validate() != nil || in.Refinement == nil || in.Definition.Validate(tenant) != nil || in.Refinement.BaseDefinition.Validate(tenant) != nil {
		return deny("compound_evidence_unavailable")
	}
	r := in.Refinement
	if r.Version != p.Version || r.ParentRelationship == "" || r.SuggestionAlgorithm != "bounded_scalar_compound_v1" || in.Kind != AutomaticDirect || in.Definition.KeyMode != "" || !strictExtension(r.BaseDefinition, in.Definition) {
		return deny("compound_definition_unsupported")
	}
	for _, pair := range in.Definition.Pairs {
		if pair.LeftTransform != nil || pair.RightTransform != nil {
			return deny("compound_definition_unsupported")
		}
	}
	if !in.Current || !in.OperatorInputsBound || !in.Exact.Valid() || !r.BaseExact.Valid() || in.Measurement == nil || !exactMeasurement(r.BaseMeasurement, r.BaseExact) || !exactMeasurement(*in.Measurement, in.Exact) {
		return deny("compound_exact_evidence_unavailable")
	}
	if r.BaseMeasurement.LeftSource != in.Measurement.LeftSource || r.BaseMeasurement.RightSource != in.Measurement.RightSource {
		return deny("compound_source_vector_changed")
	}
	if in.SemanticStatus == "conflict" || in.Competing < 0 {
		return deny("compound_semantic_conflict")
	}
	if in.SemanticStatus != "unknown" && in.SemanticStatus != "compatible" {
		return deny("invalid_semantic_status")
	}
	comparison := CompareRefinement(r.BaseExact, in.Exact)
	r.Comparison = comparison
	if in.Exact.MatchedDistinctKeys < p.MinimumDistinct {
		return deny("compound_support_below_minimum")
	}
	if !comparison.LeftImproved || p.RequireBidirectional && !comparison.RightImproved {
		return deny("compound_ambiguity_not_reduced")
	}
	left, right := reduction(r.BaseExact.MaxMatchesPerLeft, in.Exact.MaxMatchesPerLeft), reduction(r.BaseExact.MaxMatchesPerRight, in.Exact.MaxMatchesPerRight)
	observedReduction := math.Min(left, right)
	features := InferredFeatures{
		Version: p.Version, KeyType: "compound", MatchedKeys: in.Exact.MatchedDistinctKeys,
		Values: [4]float64{left, right, 1, 1},
	}
	support := &InferredSupport{
		Policy: p.ID, PolicyDigest: p.Digest(), Version: p.Version,
		// A passing compound is a fully preserved, exactly validated ambiguity
		// reduction. Rank that structural result ahead of either partial edge;
		// the measured reductions remain separately visible in Features.
		Score: 1, MinimumScore: p.MinimumReduction, Features: features,
		Measurement: *in.Measurement, Meaning: "statistical_association_not_identity_guarantee",
	}
	if observedReduction < p.MinimumReduction {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{"compound_reduction_below_operating_point"}}, support
	}
	return AutomaticRelationshipDecision{Outcome: AutomaticUse, Direction: "bidirectional", Reasons: []string{"exact_compound_ambiguity_reduction"}}, support
}

// ValidCompoundInference makes the persisted baseline, recomputed comparison,
// policy digest and published support one tamper-evident unit.
func ValidCompoundInference(tenant string, in AutomaticRelationshipEvidence) bool {
	if in.Inference == nil || in.Inference.Version != CompoundInferredRelationshipVersion || in.Refinement == nil {
		return false
	}
	copy := in
	refinement := *in.Refinement
	copy.Refinement = &refinement
	decision, support := DefaultCompoundRefinementPolicy().Assess(tenant, copy)
	return decision.Outcome == AutomaticUse && support != nil && reflect.DeepEqual(refinement.Comparison, in.Refinement.Comparison) && reflect.DeepEqual(*support, *in.Inference)
}
