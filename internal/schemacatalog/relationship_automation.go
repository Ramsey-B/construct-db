package schemacatalog

import (
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	AutomaticDirect      = "direct"
	AutomaticConstructed = "constructed"
	AutomaticHeuristic   = "heuristic"

	AutomaticUse      = "auto_use"
	AutomaticInternal = "internal_only"
	AutomaticClarify  = "clarify_when_queried"

	AutomaticVerifiedState              = "system_verified"
	SemanticRelationshipProposalVersion = "semantic-relationship-proposal-v1"
)

// SemanticRelationshipProposal is untrusted model provenance attached to a
// typed proposal. It can nominate registered operators but cannot authorize
// execution; current bindings and exact protected-source probes do that later.
type SemanticRelationshipProposal struct {
	Version         string   `json:"version"`
	PromptRevision  string   `json:"prompt_revision"`
	Rationale       string   `json:"rationale"`
	Confidence      float64  `json:"confidence"`
	Alternatives    []string `json:"alternatives,omitempty"`
	Counterexamples []string `json:"counterexamples,omitempty"`
}

func (p SemanticRelationshipProposal) Valid() bool {
	if p.Version != SemanticRelationshipProposalVersion || p.PromptRevision == "" || len(p.PromptRevision) > 128 ||
		!utf8.ValidString(p.PromptRevision) || strings.ContainsRune(p.PromptRevision, 0) ||
		p.Rationale == "" || len(p.Rationale) > 1024 || !utf8.ValidString(p.Rationale) || strings.ContainsRune(p.Rationale, 0) ||
		math.IsNaN(p.Confidence) || math.IsInf(p.Confidence, 0) || p.Confidence < 0 || p.Confidence > 1 ||
		len(p.Alternatives) > 4 || len(p.Counterexamples) > 4 {
		return false
	}
	for _, values := range [][]string{p.Alternatives, p.Counterexamples} {
		for _, value := range values {
			if value == "" || len(value) > 256 || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
				return false
			}
		}
	}
	return true
}

// AutomaticRelationshipEvidence keeps independent confidence dimensions. A
// legacy candidate rank chooses validation order, not authority. Features and
// Inference carry the separate optional host-policy association assessment.
type AutomaticRelationshipEvidence struct {
	Kind                string                          `json:"kind"`
	Format              string                          `json:"format,omitempty"`
	Definition          RelationDefinition              `json:"definition"`
	Exact               ExactRelationshipEvidence       `json:"exact"`
	Measurement         *RelationshipMeasurement        `json:"measurement,omitempty"`
	Features            *InferredFeatures               `json:"inference_features,omitempty"`
	Inference           *InferredSupport                `json:"inference,omitempty"`
	Statistical         *SketchRelationshipEvidence     `json:"statistical_inference,omitempty"`
	Strengthening       *ExactRelationshipStrengthening `json:"exact_strengthening,omitempty"`
	Refinement          *CompoundRefinementEvidence     `json:"compound_refinement,omitempty"`
	Exploration         *SemanticRelationshipProposal   `json:"semantic_exploration,omitempty"`
	ProbeSide           string                          `json:"probe_side,omitempty"` // scheduling hint, not evidence
	Probe               *RelationshipProbeEvidence      `json:"probe,omitempty"`
	SemanticStatus      string                          `json:"semantic_status"` // compatible, unknown, conflict
	Current             bool                            `json:"current"`
	OperatorInputsBound bool                            `json:"operator_inputs_bound,omitempty"`
	Competing           int                             `json:"competing,omitempty"`
	NeededByQuestion    bool                            `json:"needed_by_question,omitempty"`
}

type AutomaticRelationshipDecision struct {
	Outcome   string   `json:"outcome"`
	Direction string   `json:"direction,omitempty"`
	Reasons   []string `json:"reasons,omitempty"`
}

// AssessAutomaticRelationship applies host policy to already retrieved evidence.
// It does not scan data, publish meaning, or let an LLM approve its own guess.
func AssessAutomaticRelationship(tenant string, in AutomaticRelationshipEvidence) AutomaticRelationshipDecision {
	reasons := []string{}
	if in.Definition.Validate(tenant) != nil {
		reasons = append(reasons, "invalid_definition")
	}
	if !in.Current {
		reasons = append(reasons, "stale_evidence")
	}
	if in.Competing < 0 {
		reasons = append(reasons, "invalid_competing_count")
	}
	if in.SemanticStatus != "compatible" && in.SemanticStatus != "unknown" && in.SemanticStatus != "conflict" {
		reasons = append(reasons, "invalid_semantic_status")
	}
	if len(reasons) != 0 {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: reasons}
	}

	switch in.Kind {
	case AutomaticHeuristic:
		if in.NeededByQuestion {
			return AutomaticRelationshipDecision{Outcome: AutomaticClarify, Reasons: []string{"meaning_unproven"}}
		}
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{"meaning_unproven"}}
	case AutomaticDirect, AutomaticConstructed:
	default:
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Reasons: []string{"unsupported_candidate_kind"}}
	}

	assessment := AssessReference(in.Exact)
	direction := ""
	if assessment.LeftToRight {
		direction = "left_to_right"
	}
	if assessment.RightToLeft {
		if direction != "" {
			direction = "bidirectional"
		} else {
			direction = "right_to_left"
		}
	}
	if direction == "" {
		reasons = append(reasons, "exact_reference_policy_failed")
	}
	if in.SemanticStatus == "conflict" || in.Competing > 0 {
		return AutomaticRelationshipDecision{Outcome: AutomaticClarify, Direction: direction, Reasons: []string{"competing_meaning"}}
	}
	if in.Kind == AutomaticConstructed {
		transformed := false
		for _, pair := range in.Definition.Pairs {
			transformed = transformed || pair.LeftTransform != nil || pair.RightTransform != nil
		}
		if !transformed || !in.OperatorInputsBound {
			reasons = append(reasons, "constructed_operator_unbound")
		}
		if in.SemanticStatus != "compatible" {
			reasons = append(reasons, "constructed_meaning_unverified")
		}
		if in.Exploration != nil && (!in.Exploration.Valid() || in.Exploration.Confidence < 0.8) {
			reasons = append(reasons, "constructed_semantic_proposal_insufficient")
		}
	}
	if in.Kind == AutomaticDirect && in.SemanticStatus == "unknown" && in.Format != "uuid" {
		reasons = append(reasons, "direct_meaning_unverified")
	}
	if len(reasons) != 0 {
		return AutomaticRelationshipDecision{Outcome: AutomaticInternal, Direction: direction, Reasons: slices.Compact(reasons)}
	}
	return AutomaticRelationshipDecision{Outcome: AutomaticUse, Direction: direction}
}
