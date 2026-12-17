package schemacatalog

import (
	"slices"
	"strings"
	"testing"
)

func automaticEvidence() ExactRelationshipEvidence {
	return ExactRelationshipEvidence{
		Algorithm: "exact_grouped_keys_v1",
		Left: ExactKeyPopulation{
			Records: 60, KeyedRecords: 60, DistinctKeys: 60, MaxMultiplicity: 1, MatchedRecords: 60,
		},
		Right: ExactKeyPopulation{
			Records: 64, KeyedRecords: 64, DistinctKeys: 64, MaxMultiplicity: 1, MatchedRecords: 60,
		},
		MatchedDistinctKeys: 60,
		JoinPairs:           "60",
		MaxMatchesPerLeft:   1,
		MaxMatchesPerRight:  1,
	}
}

func automaticDefinition() RelationDefinition {
	return RelationDefinition{
		Left:  RelationEndpoint{Collection: "devices", Generation: 1},
		Right: RelationEndpoint{Collection: "users", Generation: 1},
		Pairs: []RelationPair{{Left: strings.Repeat("a", 64), Right: strings.Repeat("b", 64), Type: "string"}},
	}
}

func TestAutomaticRelationshipPolicyLanes(t *testing.T) {
	direct := AutomaticRelationshipEvidence{
		Kind: AutomaticDirect, Format: "uuid", Definition: automaticDefinition(),
		Exact: automaticEvidence(), SemanticStatus: "unknown", Current: true,
	}
	if got := AssessAutomaticRelationship("tenant", direct); got.Outcome != AutomaticUse || got.Direction != "left_to_right" {
		t.Fatal(got)
	}

	transform := &KeyTransform{
		Operator:  SegmentKeyV1,
		Fields:    []string{strings.Repeat("a", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)},
		Separator: ":",
		Prefix:    "cpe:",
	}
	constructed := direct
	constructed.Kind, constructed.Format, constructed.SemanticStatus = AutomaticConstructed, "", "compatible"
	constructed.OperatorInputsBound = true
	constructed.Definition.Pairs[0].Left = ""
	constructed.Definition.Pairs[0].LeftTransform = transform
	if got := AssessAutomaticRelationship("tenant", constructed); got.Outcome != AutomaticUse {
		t.Fatal(got)
	}
	constructed.Exploration = &SemanticRelationshipProposal{
		Version: SemanticRelationshipProposalVersion, PromptRevision: "semantic-relationship-proposal-v1",
		Rationale: "bounded typed proposal", Confidence: 0.79,
	}
	if got := AssessAutomaticRelationship("tenant", constructed); got.Outcome != AutomaticInternal || !slices.Contains(got.Reasons, "constructed_semantic_proposal_insufficient") {
		t.Fatal(got)
	}
	constructed.Exploration.Confidence = 0.8
	if got := AssessAutomaticRelationship("tenant", constructed); got.Outcome != AutomaticUse {
		t.Fatal(got)
	}

	heuristic := direct
	heuristic.Kind, heuristic.Current, heuristic.NeededByQuestion = AutomaticHeuristic, true, false
	if got := AssessAutomaticRelationship("tenant", heuristic); got.Outcome != AutomaticInternal {
		t.Fatal(got)
	}
	heuristic.NeededByQuestion = true
	if got := AssessAutomaticRelationship("tenant", heuristic); got.Outcome != AutomaticClarify {
		t.Fatal(got)
	}
}

func TestAutomaticRelationshipPolicyRejectsUnprovenAuthority(t *testing.T) {
	base := AutomaticRelationshipEvidence{
		Kind: AutomaticDirect, Definition: automaticDefinition(), Exact: automaticEvidence(),
		SemanticStatus: "compatible", Current: true,
	}
	tests := map[string]func(*AutomaticRelationshipEvidence){
		"stale":       func(v *AutomaticRelationshipEvidence) { v.Current = false },
		"partial":     func(v *AutomaticRelationshipEvidence) { v.Exact.Left.MatchedRecords-- },
		"duplicate":   func(v *AutomaticRelationshipEvidence) { v.Exact.Right.DuplicateKeys = 1 },
		"unsupported": func(v *AutomaticRelationshipEvidence) { v.Kind = "llm_free_text" },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			value := base
			mutate(&value)
			if got := AssessAutomaticRelationship("tenant", value); got.Outcome == AutomaticUse {
				t.Fatal(got)
			}
		})
	}
	base.Competing = 1
	if got := AssessAutomaticRelationship("tenant", base); got.Outcome != AutomaticClarify {
		t.Fatal(got)
	}
}

func TestConstructedInferredSupportRequiresAllEvidence(t *testing.T) {
	evidence := strictConstructedEvidence(true)
	evidence.Measurement = &RelationshipMeasurement{Version: "relationship-measurement-v2", Status: "exact", Method: evidence.Exact.Algorithm, LeftSource: "left", RightSource: "right"}
	evidence.Exploration = &SemanticRelationshipProposal{
		Version: SemanticRelationshipProposalVersion, PromptRevision: "semantic-relationship-proposal-v1",
		Rationale: "typed constructed relationship", Confidence: 0.91,
	}
	support, err := BuildConstructedInferredSupport("tenant", evidence)
	if err != nil || !support.Valid() || support.Version != ConstructedInferredRelationshipVersion || support.PolicyDigest != ConstructedInferredPolicyDigest() {
		t.Fatal(support, err)
	}
	evidence.Exploration.Confidence = 0.79
	if support, err = BuildConstructedInferredSupport("tenant", evidence); err == nil || support != nil {
		t.Fatal("model confidence bypassed policy", support, err)
	}
	evidence.Exploration.Confidence = 0.91
	evidence.Exact.Left.MatchedRecords--
	if support, err = BuildConstructedInferredSupport("tenant", evidence); err == nil || support != nil {
		t.Fatal("contradiction bypassed exact reference policy", support, err)
	}
}
