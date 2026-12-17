package schemacatalog

import "testing"

func exactStrengtheningFixture(matched int64) ExactRelationshipEvidence {
	return ExactRelationshipEvidence{
		Algorithm:           "exact_grouped_keys_v1",
		Left:                ExactKeyPopulation{Records: 100, KeyedRecords: 100, DistinctKeys: 100, MaxMultiplicity: 1, MatchedRecords: matched},
		Right:               ExactKeyPopulation{Records: 100, KeyedRecords: 100, DistinctKeys: 100, MaxMultiplicity: 1, MatchedRecords: matched},
		MatchedDistinctKeys: matched, JoinPairs: intString(matched), MaxKeyJoinPairs: "1",
		MaxMatchesPerLeft: 1, MaxMatchesPerRight: 1,
		KnownNoise: &RelationshipNoiseCounts{Version: RelationshipNoiseVersion, JoinPairs: "0"},
	}
}

func intString(v int64) string {
	if v == 100 {
		return "100"
	}
	if v == 8 {
		return "8"
	}
	return "0"
}

func exactStrengtheningFeatures(t *testing.T, evidence ExactRelationshipEvidence, base InferredSupport) InferredFeatures {
	t.Helper()
	measurement, err := MeasureExactRelationship(evidence, "left-source", "right-source")
	if err != nil {
		t.Fatal(err)
	}
	features := InferredFeatures{
		Version: InferredRelationshipVersion, KeyType: "string", MatchedKeys: evidence.MatchedDistinctKeys,
		IdentityContext: base.Features.IdentityContext, SourceContext: base.Features.SourceContext,
		PopulationNoise: noiseShares(evidence),
	}
	features.Values[0] = max(ratioValue(measurement.LeftDistinctContainment), ratioValue(measurement.RightDistinctContainment))
	features.Values[1] = max(ratioValue(measurement.LeftMembershipCoverage), ratioValue(measurement.RightMembershipCoverage))
	features.Values[2] = 1 - ratioValue(measurement.LargestKeyPairShare)
	features.Values[3] = 1
	return features
}

func exactStrengtheningBase(t *testing.T) (InferredPolicy, RelationDefinition, InferredSupport) {
	t.Helper()
	policy := sketchPolicy()
	candidate := sketchCandidate(t, "string", 128, 128, 128, 10000, 10000, true)
	definition := sketchDefinition(candidate, "string")
	decision, support := policy.AssessSketchInference("tenant", definition, "", "unknown", 0, *mustSketch(t, candidate), sketchContext("unknown"), sketchSource("unknown"))
	if decision.Outcome != AutomaticUse || support == nil {
		t.Fatal("invalid sketch fixture", decision)
	}
	return policy, definition, *support
}

func TestExactSketchStrengtheningConfirmsAndVetoes(t *testing.T) {
	policy, definition, base := exactStrengtheningBase(t)
	strongEvidence := exactStrengtheningFixture(100)
	strongFeatures := exactStrengtheningFeatures(t, strongEvidence, base)
	confirmed, decision, err := AssessExactSketchStrengthening("tenant", definition, "", policy, strongEvidence,
		"left-source", "right-source", strongFeatures, base)
	if err != nil || decision.Outcome != AutomaticUse || confirmed.Outcome != ExactStrengtheningConfirmed || !confirmed.Valid("tenant", definition, "", base) {
		t.Fatalf("exact support did not confirm: %+v %+v %v", confirmed, decision, err)
	}

	weakEvidence := exactStrengtheningFixture(8)
	weakFeatures := exactStrengtheningFeatures(t, weakEvidence, base)
	vetoed, decision, err := AssessExactSketchStrengthening("tenant", definition, "", policy, weakEvidence,
		"left-source", "right-source", weakFeatures, base)
	if err != nil || decision.Outcome != AutomaticInternal || vetoed.Outcome != ExactStrengtheningVetoed || !vetoed.Valid("tenant", definition, "", base) {
		t.Fatalf("false edge was not vetoed: %+v %+v %v", vetoed, decision, err)
	}
	found := false
	for _, reason := range vetoed.Reasons {
		found = found || reason == "exact_insufficient_string_support"
	}
	if !found {
		t.Fatal("veto omitted exact support reason", vetoed.Reasons)
	}
}

func TestExactSketchStrengtheningRejectsWrongSourceAndTampering(t *testing.T) {
	policy, definition, base := exactStrengtheningBase(t)
	evidence := exactStrengtheningFixture(100)
	features := exactStrengtheningFeatures(t, evidence, base)
	if _, _, err := AssessExactSketchStrengthening("tenant", definition, "", policy, evidence,
		"other-source", "right-source", features, base); err == nil {
		t.Fatal("wrong immutable source accepted")
	}
	wrongPopulation := evidence
	wrongPopulation.Left.Records++
	if _, _, err := AssessExactSketchStrengthening("tenant", definition, "", policy, wrongPopulation,
		"left-source", "right-source", features, base); err == nil {
		t.Fatal("exact population inconsistent with the bound sketch source accepted")
	}
	strengthening, _, err := AssessExactSketchStrengthening("tenant", definition, "", policy, evidence,
		"left-source", "right-source", features, base)
	if err != nil {
		t.Fatal(err)
	}
	strengthening.Score = 0
	if strengthening.Valid("tenant", definition, "", base) {
		t.Fatal("tampered exact score accepted")
	}
}

func TestAutomaticRelationshipRecordRetainsConfirmedAndVetoedEvidence(t *testing.T) {
	policy, definition, base := exactStrengtheningBase(t)
	makeRecord := func(evidence ExactRelationshipEvidence) AutomaticRelationshipRecord {
		features := exactStrengtheningFeatures(t, evidence, base)
		strengthening, decision, err := AssessExactSketchStrengthening("tenant", definition, "", policy, evidence,
			"left-source", "right-source", features, base)
		if err != nil {
			t.Fatal(err)
		}
		record := AutomaticRelationshipRecord{
			Revision: 1, State: AutomaticInferredState, InputRevision: "source-bound-input", Decision: decision,
			Evidence: AutomaticRelationshipEvidence{
				Kind: AutomaticDirect, Definition: definition, Statistical: base.Statistical, Inference: &base,
				Strengthening: &strengthening, SemanticStatus: "unknown", Current: true, OperatorInputsBound: true,
			},
			Bindings: []RelationBinding{{Left: Reference{Path: []string{"owner"}, Type: "string"}, Right: Reference{Path: []string{"id"}, Type: "string"}}},
		}
		record.ID, err = AutomaticRelationshipID("tenant", record.Evidence)
		if err != nil {
			t.Fatal(err)
		}
		if strengthening.Outcome == ExactStrengtheningVetoed {
			record.State, record.Bindings = AutomaticInternal, nil
		}
		return record
	}
	confirmed := makeRecord(exactStrengtheningFixture(100))
	if err := confirmed.Validate("tenant"); err != nil {
		t.Fatal("confirmed record invalid", err)
	}
	vetoed := makeRecord(exactStrengtheningFixture(8))
	if err := vetoed.Validate("tenant"); err != nil {
		t.Fatal("veto audit record invalid", err)
	}
	vetoed.State = AutomaticClarify
	vetoed.Decision.Outcome = AutomaticClarify
	if err := vetoed.Validate("tenant"); err == nil {
		t.Fatal("exact veto evidence was accepted as a clarify decision")
	}
}
