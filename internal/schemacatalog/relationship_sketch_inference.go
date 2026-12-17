package schemacatalog

import (
	"math"
	"reflect"
)

const (
	SketchInferredRelationshipVersion = "weighted-overlap-sketch-v1"
	sketchRelationshipEvidenceVersion = "relationship-overlap-sketch-v1"
)

// SketchRelationshipEvidence is bounded, value-free schema-time evidence. It is
// deliberately separate from ExactRelationshipEvidence: common-cutoff KMV
// containment is an estimate and does not establish multiplicity or business
// meaning. Complete profiler coverage and explicit source generations make it a
// useful, refreshable relationship hypothesis without another record scan.
type SketchRelationshipEvidence struct {
	Version     string              `json:"version"`
	LeftSource  string              `json:"left_source"`
	RightSource string              `json:"right_source"`
	Overlap     Overlap             `json:"overlap"`
	Weight      RelationshipWeight  `json:"weight"`
	Signals     RelationshipSignals `json:"signals"`
}

func closeFloat(a, b float64) bool { return math.Abs(a-b) <= 1e-12 }

func sameOptionalFloat(value *float64, expected float64, present bool) bool {
	if !present {
		return value == nil
	}
	return value != nil && closeFloat(*value, expected)
}

func (e SketchRelationshipEvidence) Valid() bool {
	if e.Version != sketchRelationshipEvidenceVersion || e.LeftSource == "" || e.RightSource == "" ||
		e.Signals.Version != "relationship-signals-v1" || e.Signals.MatchedDistinct != e.Overlap.Matched ||
		e.Signals.OverlapBasis != map[bool]string{false: "complete_signature_sets", true: "common_sketch_sample"}[e.Overlap.Sampled] {
		return false
	}
	w, err := WeightDiscovery(e.Overlap)
	if err != nil || !reflect.DeepEqual(w, e.Weight) {
		return false
	}
	if !sameOptionalFloat(e.Signals.LeftContainment, e.Overlap.LeftContainment, e.Overlap.LeftDistinct > 0) ||
		!sameOptionalFloat(e.Signals.RightContainment, e.Overlap.RightContainment, e.Overlap.RightDistinct > 0) {
		return false
	}
	for _, p := range []RelationshipPopulation{e.Signals.Left, e.Signals.Right} {
		// Documents counts records where the path exists, including explicit
		// nulls. InspectedScalars counts only non-null scalar values, so it may
		// legitimately be lower for a nullable foreign key. The population was
		// already range-checked by DescribeRelationship; inference only needs at
		// least one inspected scalar behind the positive distinct estimate.
		if p.Coverage != "complete" || p.RecordsProfiled < 1 || p.Documents < 1 ||
			p.InspectedScalars < 1 || p.DistinctEstimate < 1 ||
			math.IsNaN(p.DistinctEstimate) || math.IsInf(p.DistinctEstimate, 0) {
			return false
		}
	}
	return true
}

func SketchEvidence(c RelationshipCandidate) (*SketchRelationshipEvidence, error) {
	if c.State != "proposed" || c.Signals == nil || c.Left.Source == "" || c.Right.Source == "" {
		return nil, ErrField
	}
	e := &SketchRelationshipEvidence{Version: sketchRelationshipEvidenceVersion, LeftSource: c.Left.Source, RightSource: c.Right.Source, Overlap: c.Evidence, Weight: c.Weight, Signals: *c.Signals}
	if !e.Valid() {
		return nil, ErrField
	}
	return e, nil
}

// ReverseRelationshipCandidate preserves directional statistics when canonical
// endpoint ordering swaps a nomination. Field names do not participate in the
// confidence calculation; they only identify the typed bindings.
func ReverseRelationshipCandidate(c RelationshipCandidate) RelationshipCandidate {
	c.Left, c.Right = c.Right, c.Left
	c.Evidence.LeftDistinct, c.Evidence.RightDistinct = c.Evidence.RightDistinct, c.Evidence.LeftDistinct
	c.Evidence.LeftContainment, c.Evidence.RightContainment = c.Evidence.RightContainment, c.Evidence.LeftContainment
	if c.Signals != nil {
		s := *c.Signals
		s.Left, s.Right = s.Right, s.Left
		s.LeftContainment, s.RightContainment = s.RightContainment, s.LeftContainment
		c.Signals = &s
	}
	return c
}

func statisticalMeasurement(e SketchRelationshipEvidence) RelationshipMeasurement {
	return RelationshipMeasurement{
		Version: "relationship-measurement-sketch-v1", Status: "estimated", Method: e.Overlap.Algorithm,
		LeftSource: e.LeftSource, RightSource: e.RightSource,
		LeftDistinctContainment: e.Signals.LeftContainment, RightDistinctContainment: e.Signals.RightContainment,
		MatchedKeyMultiplicity: "not_measured", ConcentrationStatus: "not_measured",
	}
}

func sketchInferredFeatures(keyType, format string, evidence SketchRelationshipEvidence, identity RelationshipIdentityContext, source RelationshipSourceContext) InferredFeatures {
	containment := math.Max(evidence.Overlap.LeftContainment, evidence.Overlap.RightContainment)
	uniqueness := 0.0
	for _, population := range []RelationshipPopulation{evidence.Signals.Left, evidence.Signals.Right} {
		if population.InspectedScalars > 0 {
			uniqueness = math.Max(uniqueness, math.Min(1, population.DistinctEstimate/float64(population.InspectedScalars)))
		}
	}
	f := InferredFeatures{
		Version: SketchInferredRelationshipVersion, KeyType: keyType,
		MatchedKeys: int64(evidence.Overlap.Matched), IdentityContext: &identity, SourceContext: &source,
		Values: [4]float64{containment, evidence.Weight.Support, evidence.Weight.Sampling, uniqueness},
	}
	if format == "uuid" {
		f.IdentifierFormat = "uuid"
	}
	return f
}

// AssessSketchInference is an opt-in host policy. It never sees raw values or
// field names. Non-UUID strings require at least sixteen common-cutoff matches;
// integers require sixty-four, high containment, and compatible scope evidence.
// These are explicit operating rules for a versioned hypothesis, not a claimed
// probability. Exact validation can later strengthen or veto the edge.
func (p InferredPolicy) AssessSketchInference(tenant string, definition RelationDefinition, format, semantic string, competing int, evidence SketchRelationshipEvidence, identity RelationshipIdentityContext, source RelationshipSourceContext) (AutomaticRelationshipDecision, *InferredSupport) {
	deny := func(reason string) (AutomaticRelationshipDecision, *InferredSupport) {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{reason}}, nil
	}
	if p.Version != SketchInferredRelationshipVersion || p.Validate() != nil || definition.Validate(tenant) != nil ||
		!evidence.Valid() || len(definition.Pairs) != 1 || definition.Pairs[0].LeftTransform != nil || definition.Pairs[0].RightTransform != nil {
		return deny("sketch_inference_evidence_unavailable")
	}
	if semantic == "conflict" || competing > 0 {
		return AutomaticRelationshipDecision{Outcome: AutomaticClarify, Reasons: []string{"competing_meaning"}}, nil
	}
	if semantic != "unknown" && semantic != "compatible" || competing < 0 || !identity.Valid() || !source.Valid() {
		return deny("invalid_sketch_context")
	}
	if identity.Status == "conflict" || source.Status == "conflict" {
		return deny("scope_conflict")
	}

	o, signals := evidence.Overlap, evidence.Signals
	containment := math.Max(o.LeftContainment, o.RightContainment)
	f := sketchInferredFeatures(definition.Pairs[0].Type, format, evidence, identity, source)

	switch f.KeyType {
	case "string":
		if signals.Left.TemporalOccurrences == signals.Left.StringOccurrences && signals.Left.StringOccurrences > 0 ||
			signals.Right.TemporalOccurrences == signals.Right.StringOccurrences && signals.Right.StringOccurrences > 0 {
			f.Exclusions = append(f.Exclusions, "temporal_domain")
		}
		if f.IdentifierFormat == "uuid" {
			if o.Matched < 1 || containment < 0.9 ||
				signals.Left.UUIDOccurrences != signals.Left.StringOccurrences || signals.Right.UUIDOccurrences != signals.Right.StringOccurrences {
				f.Exclusions = append(f.Exclusions, "weak_uuid_overlap")
			}
		} else if !o.EnoughSupport || o.Matched < 16 || containment < 0.75 ||
			math.Min(signals.Left.DistinctEstimate, signals.Right.DistinctEstimate) < 16 {
			f.Exclusions = append(f.Exclusions, "insufficient_string_support")
		}
	case "integer":
		compatible := identity.Status == "compatible" || source.Status == "compatible" || semantic == "compatible"
		if !compatible || !o.EnoughSupport || o.Matched < 64 || containment < 0.9 ||
			math.Min(signals.Left.DistinctEstimate, signals.Right.DistinctEstimate) < 64 {
			f.Exclusions = append(f.Exclusions, "integer_scope_or_support_unresolved")
		}
	default:
		f.Exclusions = append(f.Exclusions, "unsupported_standalone_type")
	}
	if len(f.Exclusions) > 0 {
		return deny(f.Exclusions[0])
	}
	score, err := p.Score(f)
	if err != nil {
		return deny("invalid_sketch_policy_or_features")
	}
	support := &InferredSupport{
		Policy: p.ID, PolicyDigest: p.Digest(), Version: SketchInferredRelationshipVersion,
		Score: score, MinimumScore: p.MinimumScore, Features: f,
		Measurement: statisticalMeasurement(evidence), Statistical: &evidence,
		Meaning: "statistical_association_not_identity_guarantee",
	}
	if score < p.MinimumScore {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{"below_inferred_operating_point"}}, support
	}
	return AutomaticRelationshipDecision{Outcome: AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_overlap_sketch"}}, support
}

func sketchBinding(field RelationshipField, typ string) (Reference, error) {
	ref, err := ParseProfilePath(field.Path)
	if err != nil {
		return Reference{}, err
	}
	ref.Type = typ
	return ref, nil
}

// BindSketchCandidate creates the same literal path/array binding later checked
// against current generations by normal query authorization.
func BindSketchCandidate(c RelationshipCandidate, definition RelationDefinition) ([]RelationBinding, error) {
	if len(definition.Pairs) != 1 || definition.Pairs[0].LeftTransform != nil || definition.Pairs[0].RightTransform != nil {
		return nil, ErrField
	}
	if c.Left.Collection != definition.Left.Collection || c.Right.Collection != definition.Right.Collection {
		c = ReverseRelationshipCandidate(c)
	}
	if c.Left.Collection != definition.Left.Collection || c.Right.Collection != definition.Right.Collection ||
		c.Left.FieldID != definition.Pairs[0].Left || c.Right.FieldID != definition.Pairs[0].Right {
		return nil, ErrField
	}
	p := definition.Pairs[0]
	left, err := sketchBinding(c.Left, p.Type)
	if err != nil {
		return nil, err
	}
	right, err := sketchBinding(c.Right, p.Type)
	if err != nil {
		return nil, err
	}
	if definition.KeyMode == "" && (len(left.ArrayPaths) > 0 || len(right.ArrayPaths) > 0) {
		return nil, ErrField
	}
	if definition.KeyMode == ElementTupleV1 {
		if _, err = CorrelatedArrayChain(left.ArrayPaths); err != nil {
			return nil, err
		}
		if _, err = CorrelatedArrayChain(right.ArrayPaths); err != nil {
			return nil, err
		}
	}
	return []RelationBinding{{Left: left, Right: right}}, nil
}
