package schemacatalog

import (
	"math"
	"reflect"
)

const (
	ExactRelationshipStrengtheningVersion = "exact-relationship-strengthening-v1"
	ExactStrengtheningConfirmed           = "confirmed"
	ExactStrengtheningVetoed              = "vetoed"
)

// ExactRelationshipStrengthening is a later, source-bound check of a relationship
// that was already made usable from complete schema-time sketch evidence. It does
// not replace or relabel that statistical evidence. A confirmed relationship stays
// system_inferred; a veto makes it non-executable while retaining both proofs for
// inspection.
type ExactRelationshipStrengthening struct {
	Version     string                    `json:"version"`
	Outcome     string                    `json:"outcome"`
	Policy      InferredPolicy            `json:"policy"`
	Evidence    ExactRelationshipEvidence `json:"evidence"`
	Measurement RelationshipMeasurement   `json:"measurement"`
	Features    InferredFeatures          `json:"features"`
	Score       float64                   `json:"score"`
	Reasons     []string                  `json:"reasons"`
}

func ratioValue(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

func exactStrengtheningFeaturesValid(definition RelationDefinition, format string, evidence ExactRelationshipEvidence, measurement RelationshipMeasurement, features InferredFeatures, base InferredSupport) bool {
	if len(definition.Pairs) != 1 || features.Version != InferredRelationshipVersion ||
		features.KeyType != definition.Pairs[0].Type || features.MatchedKeys != evidence.MatchedDistinctKeys ||
		features.IdentifierFormat != format || !reflect.DeepEqual(features.IdentityContext, base.Features.IdentityContext) ||
		!reflect.DeepEqual(features.SourceContext, base.Features.SourceContext) ||
		!reflect.DeepEqual(features.PopulationNoise, noiseShares(evidence)) {
		return false
	}
	expected := [4]float64{
		math.Max(ratioValue(measurement.LeftDistinctContainment), ratioValue(measurement.RightDistinctContainment)),
		math.Max(ratioValue(measurement.LeftMembershipCoverage), ratioValue(measurement.RightMembershipCoverage)),
		0,
		0,
	}
	if measurement.LargestKeyPairShare != nil {
		expected[2] = 1 - *measurement.LargestKeyPairShare
	}
	for _, population := range []ExactKeyPopulation{evidence.Left, evidence.Right} {
		denominator := population.KeyedRecords
		if evidence.Algorithm == "exact_parent_key_memberships_v1" {
			denominator = population.KeyMemberships
		}
		if denominator > 0 {
			expected[3] = math.Max(expected[3], float64(population.DistinctKeys)/float64(denominator))
		}
	}
	for i := range expected {
		if !closeFloat(features.Values[i], expected[i]) {
			return false
		}
	}
	if features.KnownNoiseShare != nil && !unit(*features.KnownNoiseShare) {
		return false
	}
	return true
}

func exactStrengtheningScore(policy InferredPolicy, features InferredFeatures) (float64, error) {
	// The exact lane always applies population noise when it is available. The
	// sketch lane cannot know this distribution. Clear the small-domain hint so
	// one observation is not discounted twice, then apply the strongest exact
	// population share once.
	scored := features
	scored.KnownNoiseShare = nil
	score, err := policy.Score(scored)
	if err != nil {
		return 0, err
	}
	if n := features.PopulationNoise; n != nil {
		score *= 1 - math.Max(math.Max(n.Distinct, n.LeftMembership), math.Max(n.RightMembership, n.Pairs))
	}
	return score, nil
}

// AssessExactSketchStrengthening applies deterministic whole-population checks
// at the exact immutable sources named by the original sketch. It strengthens
// structural support; it still does not claim business meaning or identity.
func AssessExactSketchStrengthening(tenant string, definition RelationDefinition, format string, policy InferredPolicy, evidence ExactRelationshipEvidence, leftSource, rightSource string, features InferredFeatures, base InferredSupport) (ExactRelationshipStrengthening, AutomaticRelationshipDecision, error) {
	var out ExactRelationshipStrengthening
	if definition.Validate(tenant) != nil || policy.Version != SketchInferredRelationshipVersion || policy.Validate() != nil ||
		!base.Valid() || base.Version != SketchInferredRelationshipVersion || base.Statistical == nil ||
		policy.ID != base.Policy || policy.Digest() != base.PolicyDigest || policy.MinimumScore != base.MinimumScore ||
		leftSource == "" || rightSource == "" || leftSource != base.Statistical.LeftSource || rightSource != base.Statistical.RightSource ||
		!evidence.Valid() || evidence.Left.Records != base.Statistical.Signals.Left.RecordsProfiled ||
		evidence.Right.Records != base.Statistical.Signals.Right.RecordsProfiled {
		return out, AutomaticRelationshipDecision{}, ErrField
	}
	measurement, err := MeasureExactRelationship(evidence, leftSource, rightSource)
	if err != nil || !exactStrengtheningFeaturesValid(definition, format, evidence, measurement, features, base) {
		return out, AutomaticRelationshipDecision{}, ErrField
	}
	score, err := exactStrengtheningScore(policy, features)
	if err != nil {
		return out, AutomaticRelationshipDecision{}, err
	}
	reasons := []string{}
	containment := math.Max(ratioValue(measurement.LeftDistinctContainment), ratioValue(measurement.RightDistinctContainment))
	minimumDistinct := min(evidence.Left.DistinctKeys, evidence.Right.DistinctKeys)
	switch features.KeyType {
	case "string":
		if features.PopulationNoise == nil {
			reasons = append(reasons, "exact_noise_unmeasured")
		}
		if format == "uuid" {
			if evidence.MatchedDistinctKeys < 1 || containment < 0.9 {
				reasons = append(reasons, "exact_weak_uuid_overlap")
			}
		} else if evidence.MatchedDistinctKeys < 16 || containment < 0.75 || minimumDistinct < 16 {
			reasons = append(reasons, "exact_insufficient_string_support")
		}
	case "integer":
		compatible := base.Features.IdentityContext != nil && base.Features.IdentityContext.Status == "compatible" ||
			base.Features.SourceContext != nil && base.Features.SourceContext.Status == "compatible"
		if !compatible || evidence.MatchedDistinctKeys < 64 || containment < 0.9 || minimumDistinct < 64 {
			reasons = append(reasons, "exact_integer_scope_or_support_unresolved")
		}
	default:
		reasons = append(reasons, "exact_unsupported_key_type")
	}
	if len(features.Exclusions) > 0 {
		reasons = append(reasons, "exact_feature_exclusion")
	}
	if score < policy.MinimumScore {
		reasons = append(reasons, "exact_below_inferred_operating_point")
	}
	out = ExactRelationshipStrengthening{
		Version: ExactRelationshipStrengtheningVersion, Policy: policy, Evidence: evidence,
		Measurement: measurement, Features: features, Score: score,
	}
	decision := AutomaticRelationshipDecision{Outcome: AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_overlap_sketch_exact_strengthened"}}
	if len(reasons) == 0 {
		out.Outcome, out.Reasons = ExactStrengtheningConfirmed, []string{"exact_population_supports_inference"}
		return out, decision, nil
	}
	out.Outcome, out.Reasons = ExactStrengtheningVetoed, reasons
	decision = AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: append([]string{"exact_strengthening_veto"}, reasons...)}
	return out, decision, nil
}

func (s ExactRelationshipStrengthening) Valid(tenant string, definition RelationDefinition, format string, base InferredSupport) bool {
	if s.Version != ExactRelationshipStrengtheningVersion || (s.Outcome != ExactStrengtheningConfirmed && s.Outcome != ExactStrengtheningVetoed) ||
		math.IsNaN(s.Score) || math.IsInf(s.Score, 0) || s.Score < 0 || s.Score > 1 || len(s.Reasons) == 0 || len(s.Reasons) > 8 {
		return false
	}
	expected, _, err := AssessExactSketchStrengthening(tenant, definition, format, s.Policy, s.Evidence,
		s.Measurement.LeftSource, s.Measurement.RightSource, s.Features, base)
	return err == nil && reflect.DeepEqual(s, expected)
}
