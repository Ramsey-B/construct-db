package schemacatalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

const InferredRelationshipVersion = "weighted-association-v1"
const FrequencyInferredRelationshipVersion = "weighted-association-frequency-v2"
const DirectInferredRelationshipVersion = "weighted-association-evidence-v3"
const ScopedDirectInferredRelationshipVersion = "weighted-association-evidence-v4"
const CompoundInferredRelationshipVersion = "compound-refinement-v1"
const AutomaticInferredState = "system_inferred"

// InferredPolicy is immutable HOST configuration, never model/request input.
// Evaluation selects weights and a boundary; changing the default is an explicit
// versioned rollout decision, never runtime learning or model/request input.
// Scores are support rankings, not probabilities of business meaning.
type InferredPolicy struct {
	ID           string     `json:"id"`
	Version      string     `json:"version"`
	Weights      [4]float64 `json:"weights"` // distinct containment, membership coverage, spread, uniqueness
	MinimumScore float64    `json:"minimum_score"`
}

// DefaultInferredPolicy is the qualified product operating point. Keep this
// literal identical to policies/direct-association-v2.json; the artifact remains
// the human-readable calibration and deployment record.
func DefaultInferredPolicy() InferredPolicy {
	return InferredPolicy{
		ID: "direct-association-v2", Version: ScopedDirectInferredRelationshipVersion,
		Weights: [4]float64{0.4, 0.2, 0, 0.4}, MinimumScore: 0.55,
	}
}

func (p InferredPolicy) Validate() error {
	if !ValidMeaningID(p.ID) || !inferredPolicyVersion(p.Version) || !unit(p.MinimumScore) || p.MinimumScore == 0 {
		return ErrSearch
	}
	var sum float64
	for _, w := range p.Weights {
		if !unit(w) {
			return ErrSearch
		}
		sum += w
	}
	if math.Abs(sum-1) > 1e-9 {
		return ErrSearch
	}
	return nil
}
func (p InferredPolicy) Digest() string {
	b, _ := json.Marshal(p)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func unit(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 1 }
func inferredPolicyVersion(v string) bool {
	return v == InferredRelationshipVersion || v == FrequencyInferredRelationshipVersion || v == DirectInferredRelationshipVersion || v == ScopedDirectInferredRelationshipVersion || v == SketchInferredRelationshipVersion
}
func frequencyAwarePolicy(v string) bool {
	return v == FrequencyInferredRelationshipVersion || v == DirectInferredRelationshipVersion || v == ScopedDirectInferredRelationshipVersion
}
func inferredSupportVersion(v string) bool {
	return inferredPolicyVersion(v) || v == CompoundInferredRelationshipVersion || v == ConstructedInferredRelationshipVersion
}

// Features are computed from protected-source measurements and existing field
// metadata. No names, raw examples, retained hashes, or ID-role labels are used.
type InferredFeatures struct {
	Version          string                       `json:"version"`
	Values           [4]float64                   `json:"values"`
	KeyType          string                       `json:"key_type"`
	IdentifierFormat string                       `json:"identifier_format,omitempty"`
	MatchedKeys      int64                        `json:"matched_keys"`
	KnownNoiseShare  *float64                     `json:"known_noise_distinct_share"`
	PopulationNoise  *RelationshipNoiseShares     `json:"population_noise,omitempty"`
	IdentityContext  *RelationshipIdentityContext `json:"identity_context,omitempty"`
	SourceContext    *RelationshipSourceContext   `json:"source_context,omitempty"`
	Exclusions       []string                     `json:"exclusions,omitempty"`
}
type InferredSupport struct {
	Policy       string                      `json:"policy"`
	PolicyDigest string                      `json:"policy_digest"`
	Version      string                      `json:"version"`
	Score        float64                     `json:"score"`
	MinimumScore float64                     `json:"minimum_score"`
	Features     InferredFeatures            `json:"features"`
	Measurement  RelationshipMeasurement     `json:"measurement"`
	Statistical  *SketchRelationshipEvidence `json:"statistical,omitempty"`
	Meaning      string                      `json:"meaning"`
}

func (s InferredSupport) Valid() bool {
	if b, e := hex.DecodeString(s.PolicyDigest); e != nil || len(b) != sha256.Size {
		return false
	}
	if !ValidMeaningID(s.Policy) || !inferredSupportVersion(s.Version) || !unit(s.Score) || !unit(s.MinimumScore) || s.MinimumScore == 0 || s.Score < s.MinimumScore || s.Features.MatchedKeys <= 0 || len(s.Features.Exclusions) > 0 || s.Meaning != "statistical_association_not_identity_guarantee" {
		return false
	}
	if s.Version == SketchInferredRelationshipVersion {
		if s.Statistical == nil || !s.Statistical.Valid() || s.Features.IdentityContext == nil || s.Features.SourceContext == nil ||
			(s.Features.KeyType != "string" && s.Features.KeyType != "integer") ||
			!reflect.DeepEqual(s.Measurement, statisticalMeasurement(*s.Statistical)) ||
			!reflect.DeepEqual(s.Features, sketchInferredFeatures(s.Features.KeyType, s.Features.IdentifierFormat, *s.Statistical, *s.Features.IdentityContext, *s.Features.SourceContext)) {
			return false
		}
	} else if s.Version == CompoundInferredRelationshipVersion {
		if s.Features.Version != CompoundInferredRelationshipVersion || s.Features.KeyType != "compound" || s.Features.KnownNoiseShare != nil || s.Features.PopulationNoise != nil {
			return false
		}
	} else if s.Version == ConstructedInferredRelationshipVersion {
		if s.Policy != ConstructedInferredPolicyID || s.PolicyDigest != ConstructedInferredPolicyDigest() ||
			s.Features.Version != ConstructedInferredRelationshipVersion || s.Features.KeyType != "constructed" ||
			s.Features.KnownNoiseShare != nil || s.Features.PopulationNoise != nil || s.MinimumScore != 0.8 {
			return false
		}
	} else if s.Features.Version != InferredRelationshipVersion {
		return false
	}
	if s.Version != SketchInferredRelationshipVersion && (s.Measurement.LeftSource == "" || s.Measurement.RightSource == "" || s.Statistical != nil) {
		return false
	}
	if s.Features.PopulationNoise != nil && !s.Features.PopulationNoise.Valid() {
		return false
	}
	if s.Features.IdentifierFormat != "" && s.Features.IdentifierFormat != "uuid" {
		return false
	}
	if s.Features.IdentityContext != nil && (!s.Features.IdentityContext.Valid() || frequencyAwarePolicy(s.Version) && s.Features.IdentityContext.Status == "conflict") {
		return false
	}
	if s.Features.SourceContext != nil && (!s.Features.SourceContext.Valid() || frequencyAwarePolicy(s.Version) && s.Features.SourceContext.Status == "conflict") {
		return false
	}
	if frequencyAwarePolicy(s.Version) && s.Features.KeyType == "string" && s.Features.PopulationNoise == nil {
		return false
	}
	for _, v := range s.Features.Values {
		if !unit(v) {
			return false
		}
	}
	return s.Features.KnownNoiseShare == nil || unit(*s.Features.KnownNoiseShare)
}

// BuildInferredFeatures supports a single typed direct association, scalar or
// same-member array. Constructed/compound meaning retains its existing lane.
func BuildInferredFeatures(d RelationDefinition, e ExactRelationshipEvidence, left, right Generation) (InferredFeatures, error) {
	f := InferredFeatures{Version: InferredRelationshipVersion, MatchedKeys: e.MatchedDistinctKeys}
	if !e.Valid() || len(d.Pairs) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
		return f, ErrField
	}
	p := d.Pairs[0]
	f.KeyType = p.Type
	f.PopulationNoise = noiseShares(e)
	find := func(g Generation, id string) (jsonprofile.Field, bool) {
		for _, v := range g.Profile.Fields {
			if v.ID == id {
				return v, true
			}
		}
		return jsonprofile.Field{}, false
	}
	l, lok := find(left, p.Left)
	r, rok := find(right, p.Right)
	if !lok || !rok {
		return f, ErrField
	}
	if p.Type == "string" && l.Types["string"] > 0 && r.Types["string"] > 0 &&
		l.Formats["uuid-shaped"] == l.Types["string"] && r.Formats["uuid-shaped"] == r.Types["string"] {
		f.IdentifierFormat = "uuid"
	}
	m, err := MeasureExactRelationship(e, left.Profile.Source.Snapshot, right.Profile.Source.Snapshot)
	if err != nil {
		return f, err
	}
	maxRatio := func(a, b *float64) float64 {
		v := 0.0
		if a != nil {
			v = *a
		}
		if b != nil {
			v = max(v, *b)
		}
		return v
	}
	f.Values[0] = maxRatio(m.LeftDistinctContainment, m.RightDistinctContainment)
	f.Values[1] = maxRatio(m.LeftMembershipCoverage, m.RightMembershipCoverage)
	if m.LargestKeyPairShare == nil {
		f.Exclusions = append(f.Exclusions, "concentration_not_measured")
	} else {
		f.Values[2] = 1 - *m.LargestKeyPairShare
	}
	for _, pop := range []ExactKeyPopulation{e.Left, e.Right} {
		den := pop.KeyedRecords
		if e.Algorithm == "exact_parent_key_memberships_v1" {
			den = pop.KeyMemberships
		}
		if den > 0 {
			f.Values[3] = max(f.Values[3], float64(pop.DistinctKeys)/float64(den))
		}
	}
	if p.Type != "string" && p.Type != "integer" {
		f.Exclusions = append(f.Exclusions, "unsupported_standalone_type")
	}
	for _, field := range []jsonprofile.Field{l, r} {
		if p.Type == "string" && field.Types["string"] > 0 && field.Formats["iso-date"]+field.Formats["rfc3339-date-time"] == field.Types["string"] {
			f.Exclusions = append(f.Exclusions, "temporal_domain")
		}
	}
	// Inspect only complete, already retained small domains, never examples.
	// This measures distinct contamination, NOT record-frequency contamination.
	if p.Type == "string" && l.Domain != nil && r.Domain != nil && l.ValidateDomain() == nil && r.ValidateDomain() == nil {
		lv := map[string]bool{}
		for _, v := range l.Domain.JSON {
			lv[v] = true
		}
		var matched, noisy int64
		for _, v := range r.Domain.JSON {
			if !lv[v] {
				continue
			}
			matched++
			var s string
			if json.Unmarshal([]byte(v), &s) != nil {
				return f, ErrField
			}
			if KnownRelationshipNoise(strings.TrimSpace(s)) {
				noisy++
			}
		}
		if matched != e.MatchedDistinctKeys {
			return f, ErrConflict
		}
		if matched > 0 {
			share := float64(noisy) / float64(matched)
			f.KnownNoiseShare = &share
			if noisy == matched {
				f.Exclusions = append(f.Exclusions, "only_known_noise_matches")
			}
		}
	}
	return f, nil
}

// Score preserves v1's small-domain behavior. V2 and v3 require measured string
// noise and discount correlated contamination once, by its strongest observed share.
func (p InferredPolicy) Score(f InferredFeatures) (float64, error) {
	if p.Validate() != nil || (f.Version != InferredRelationshipVersion && !(p.Version == SketchInferredRelationshipVersion && f.Version == SketchInferredRelationshipVersion)) || f.MatchedKeys < 0 {
		return 0, ErrSearch
	}
	score := 0.0
	for i, v := range f.Values {
		if !unit(v) {
			return 0, ErrField
		}
		score += v * p.Weights[i]
	}
	if frequencyAwarePolicy(p.Version) && f.KeyType == "string" {
		n := f.PopulationNoise
		if n == nil || !n.Valid() {
			return 0, ErrField
		}
		// Do not count correlated observations as independent votes. Discount by
		// the strongest measured contamination, not a product of confidence terms.
		score *= 1 - max(n.Distinct, n.LeftMembership, n.RightMembership, n.Pairs)
	} else if f.KnownNoiseShare != nil {
		if !unit(*f.KnownNoiseShare) {
			return 0, ErrField
		}
		score *= 1 - *f.KnownNoiseShare
	}
	return min(1, score), nil
}

func (p InferredPolicy) Assess(tenant string, in AutomaticRelationshipEvidence) (AutomaticRelationshipDecision, *InferredSupport) {
	deny := func(reason string) (AutomaticRelationshipDecision, *InferredSupport) {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{reason}}, nil
	}
	if in.Definition.Validate(tenant) != nil || !in.Current || !in.Exact.Valid() || in.Measurement == nil || in.Features == nil {
		return deny("inference_evidence_unavailable")
	}
	if in.Kind != AutomaticDirect || len(in.Definition.Pairs) != 1 || in.Definition.Pairs[0].LeftTransform != nil || in.Definition.Pairs[0].RightTransform != nil {
		return deny("inference_kind_unsupported")
	}
	if in.SemanticStatus == "conflict" || in.Competing > 0 {
		return AutomaticRelationshipDecision{Outcome: AutomaticClarify, Reasons: []string{"competing_meaning"}}, nil
	}
	if in.SemanticStatus != "unknown" && in.SemanticStatus != "compatible" || in.Competing < 0 {
		return deny("invalid_semantic_status")
	}
	f := *in.Features
	compatible := in.SemanticStatus == "compatible"
	identityCompatible := false
	if frequencyAwarePolicy(p.Version) && f.IdentityContext != nil {
		if !f.IdentityContext.Valid() {
			return deny("invalid_identity_context")
		}
		if f.IdentityContext.Status == "conflict" {
			return deny("identity_scope_conflict")
		}
		identityCompatible = f.IdentityContext.Status == "compatible"
		compatible = compatible || identityCompatible
	}
	if frequencyAwarePolicy(p.Version) && f.SourceContext != nil {
		if !f.SourceContext.Valid() {
			return deny("invalid_source_context")
		}
		if f.SourceContext.Status == "conflict" {
			return deny("source_context_conflict")
		}
	}
	if f.KeyType != in.Definition.Pairs[0].Type || f.MatchedKeys != in.Exact.MatchedDistinctKeys || f.MatchedKeys == 0 || len(f.Exclusions) > 0 {
		return deny("excluded_or_unmeasured_association")
	}
	if (p.Version == DirectInferredRelationshipVersion || p.Version == ScopedDirectInferredRelationshipVersion) && f.KeyType == "string" && f.MatchedKeys == 1 &&
		in.Exact.Left.DistinctKeys == 1 && in.Exact.Right.DistinctKeys == 1 && f.Values[2] == 0 && f.IdentifierFormat != "uuid" &&
		(p.Version == DirectInferredRelationshipVersion || !identityCompatible) {
		return deny("low_information_constant")
	}
	if f.KeyType != "string" && !(f.KeyType == "integer" && compatible) {
		return deny("integer_scope_unresolved")
	}
	score, err := p.Score(f)
	if err != nil {
		return deny("invalid_inference_policy_or_features")
	}
	support := &InferredSupport{Policy: p.ID, PolicyDigest: p.Digest(), Version: p.Version, Score: score, MinimumScore: p.MinimumScore, Features: f, Measurement: *in.Measurement, Meaning: "statistical_association_not_identity_guarantee"}
	if score < p.MinimumScore {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{"below_inferred_operating_point"}}, support
	}
	return AutomaticRelationshipDecision{Outcome: AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_association"}}, support
}
