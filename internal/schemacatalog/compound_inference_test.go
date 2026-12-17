package schemacatalog

import (
	"strings"
	"testing"
)

func compoundInferenceFixture(t *testing.T) AutomaticRelationshipEvidence {
	t.Helper()
	baseDefinition := automaticDefinition()
	definition := baseDefinition
	definition.Pairs = append(append([]RelationPair(nil), definition.Pairs...), RelationPair{Left: strings.Repeat("c", 64), Right: strings.Repeat("d", 64), Type: "string"})
	base, exact := refinementEvidence(8, 4, "128"), refinementEvidence(32, 1, "32")
	baseMeasurement, err := MeasureExactRelationship(base, "left-cut", "right-cut")
	if err != nil {
		t.Fatal(err)
	}
	measurement, err := MeasureExactRelationship(exact, "left-cut", "right-cut")
	if err != nil {
		t.Fatal(err)
	}
	return AutomaticRelationshipEvidence{
		Kind: AutomaticDirect, Definition: definition, Exact: exact,
		Measurement: &measurement, SemanticStatus: "unknown", Current: true, OperatorInputsBound: true,
		Refinement: &CompoundRefinementEvidence{
			Version: CompoundRefinementPolicyVersion, ParentRelationship: "auto.parent",
			SuggestionAlgorithm: "bounded_scalar_compound_v1", BaseDefinition: baseDefinition,
			BaseExact: base, BaseMeasurement: baseMeasurement,
		},
	}
}

func TestCompoundRefinementPolicyUsesExactImprovement(t *testing.T) {
	policy := DefaultCompoundRefinementPolicy()
	evidence := compoundInferenceFixture(t)
	decision, support := policy.Assess("tenant", evidence)
	if decision.Outcome != AutomaticUse || decision.Direction != "bidirectional" || support == nil || !support.Valid() {
		t.Fatal(decision, support, evidence.Refinement.Comparison)
	}
	if !evidence.Refinement.Comparison.LeftImproved || !evidence.Refinement.Comparison.RightImproved {
		t.Fatal("policy did not persist its recomputed comparison", evidence.Refinement.Comparison)
	}
}

func TestCompoundRefinementPolicyRejectsStructuralTraps(t *testing.T) {
	policy := DefaultCompoundRefinementPolicy()
	for name, mutate := range map[string]func(*AutomaticRelationshipEvidence){
		"stale": func(e *AutomaticRelationshipEvidence) { e.Current = false },
		"source_changed": func(e *AutomaticRelationshipEvidence) {
			e.Measurement.RightSource = "new-cut"
		},
		"constant_status": func(e *AutomaticRelationshipEvidence) {
			e.Exact = e.Refinement.BaseExact
			m, _ := MeasureExactRelationship(e.Exact, "left-cut", "right-cut")
			e.Measurement = &m
		},
		"incomplete_component": func(e *AutomaticRelationshipEvidence) {
			e.Exact.Left.KeyedRecords--
			e.Exact.Left.MatchedRecords--
		},
		"array_tuple": func(e *AutomaticRelationshipEvidence) { e.Definition.KeyMode = ElementTupleV1 },
		"transformed": func(e *AutomaticRelationshipEvidence) {
			e.Definition.Pairs[1].Left = ""
			e.Definition.Pairs[1].LeftTransform = &KeyTransform{Operator: SegmentKeyV1, Fields: []string{strings.Repeat("c", 64)}, Separator: ":"}
		},
		"semantic_conflict": func(e *AutomaticRelationshipEvidence) { e.SemanticStatus = "conflict" },
	} {
		t.Run(name, func(t *testing.T) {
			evidence := compoundInferenceFixture(t)
			mutate(&evidence)
			if decision, support := policy.Assess("tenant", evidence); decision.Outcome == AutomaticUse || support != nil && support.Valid() {
				t.Fatal(decision, support)
			}
		})
	}
}
