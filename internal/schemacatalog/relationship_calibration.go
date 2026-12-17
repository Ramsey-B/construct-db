package schemacatalog

import (
	"sort"
)

// LabeledAssociation labels semantic usefulness, not just equal-value joinability.
// Keep development and held-out families separate in the invoking evaluator.
type LabeledAssociation struct {
	Evidence AutomaticRelationshipEvidence
	Useful   bool
}
type AssociationEvaluation struct {
	TruePositive  int `json:"true_positive"`
	FalsePositive int `json:"false_positive"`
	TrueNegative  int `json:"true_negative"`
	FalseNegative int `json:"false_negative"`
}

// RelationshipEvaluationCase is an offline, labeled evaluation row. Candidate
// records whether nomination found the edge before policy is applied. Useful is
// the domain label for a relationship that may be used automatically. Preferred
// is narrower: it identifies the one edge a question should select from a
// SelectionSet. Keeping these labels separate prevents a candidate-recall miss
// from being reported as a policy miss, or a useful-but-wrong edge from being
// counted as a correct question selection.
type RelationshipEvaluationCase struct {
	ID           string                        `json:"id"`
	Family       string                        `json:"family"`
	SelectionSet string                        `json:"selection_set,omitempty"`
	Candidate    bool                          `json:"candidate"`
	Useful       bool                          `json:"useful"`
	Preferred    bool                          `json:"preferred,omitempty"`
	Selected     bool                          `json:"selected,omitempty"`
	Evidence     AutomaticRelationshipEvidence `json:"evidence"`
}

type RelationshipStageEvaluation struct {
	Cases         int                   `json:"cases"`
	Candidate     AssociationEvaluation `json:"candidate"`
	Authorization AssociationEvaluation `json:"authorization"`
	Selection     AssociationEvaluation `json:"selection"`
}

type RelationshipPipelineEvaluation struct {
	RelationshipStageEvaluation
	Families map[string]RelationshipStageEvaluation `json:"families"`
}

func updateAssociation(out *AssociationEvaluation, actual, predicted bool) {
	switch {
	case predicted && actual:
		out.TruePositive++
	case predicted:
		out.FalsePositive++
	case actual:
		out.FalseNegative++
	default:
		out.TrueNegative++
	}
}

// EvaluateRelationshipPipeline evaluates the three independently useful stages
// of automatic relationship use. Direct one-pair relationships take the weighted
// policy lane; autonomous compound refinements take their separately versioned
// exact-refinement lane; legacy constructed/compound evidence takes the strict
// verified lane used by the runtime worker. Authorization is measured only among nominated
// candidates. Selection compares an externally observed Selected edge (from a
// model, scripted planner, or ranking diagnostic) with the one Preferred edge in
// each authored question set. The evaluator does not pretend association strength
// is the query planner. Labels and family names never enter runtime scoring.
func EvaluateRelationshipPipeline(tenant string, p InferredPolicy, cases []RelationshipEvaluationCase) (RelationshipPipelineEvaluation, error) {
	if p.Validate() != nil || len(cases) == 0 || len(cases) > 4096 {
		return RelationshipPipelineEvaluation{}, ErrSearch
	}
	out := RelationshipPipelineEvaluation{Families: map[string]RelationshipStageEvaluation{}}
	type assessed struct {
		row  RelationshipEvaluationCase
		auto bool
	}
	rows := make([]assessed, len(cases))
	groups := map[string][]int{}
	preferred := map[string]int{}
	selected := map[string]int{}
	ids := map[string]bool{}
	for i, row := range cases {
		if !ValidMeaningID(row.ID) || ids[row.ID] || !ValidMeaningID(row.Family) ||
			(row.Preferred || row.Selected) && row.SelectionSet == "" ||
			row.SelectionSet != "" && !ValidMeaningID(row.SelectionSet) {
			return RelationshipPipelineEvaluation{}, ErrSearch
		}
		ids[row.ID] = true
		out.Cases++
		family := out.Families[row.Family]
		family.Cases++
		updateAssociation(&out.Candidate, row.Useful, row.Candidate)
		updateAssociation(&family.Candidate, row.Useful, row.Candidate)
		rows[i].row = row
		if row.Candidate {
			var decision AutomaticRelationshipDecision
			direct := row.Evidence.Kind == AutomaticDirect && len(row.Evidence.Definition.Pairs) == 1 && row.Evidence.Definition.Pairs[0].LeftTransform == nil && row.Evidence.Definition.Pairs[0].RightTransform == nil
			if direct {
				decision, _ = p.Assess(tenant, row.Evidence)
			} else if row.Evidence.Refinement != nil {
				decision, _ = DefaultCompoundRefinementPolicy().Assess(tenant, row.Evidence)
			} else {
				decision = AssessAutomaticRelationship(tenant, row.Evidence)
			}
			rows[i].auto = decision.Outcome == AutomaticUse
			updateAssociation(&out.Authorization, row.Useful, rows[i].auto)
			updateAssociation(&family.Authorization, row.Useful, rows[i].auto)
		}
		if row.SelectionSet != "" {
			groups[row.SelectionSet] = append(groups[row.SelectionSet], i)
			if row.Preferred {
				preferred[row.SelectionSet]++
			}
			if row.Selected {
				selected[row.SelectionSet]++
			}
		}
		out.Families[row.Family] = family
	}
	for id := range groups {
		if preferred[id] != 1 || selected[id] > 1 || len(groups[id]) < 2 {
			return RelationshipPipelineEvaluation{}, ErrSearch
		}
	}
	for _, row := range rows {
		if row.row.SelectionSet == "" {
			continue
		}
		family := out.Families[row.row.Family]
		updateAssociation(&out.Selection, row.row.Preferred, row.row.Selected)
		updateAssociation(&family.Selection, row.row.Preferred, row.row.Selected)
		out.Families[row.row.Family] = family
	}
	return out, nil
}

func EvaluateInferredPolicy(tenant string, p InferredPolicy, cases []LabeledAssociation) AssociationEvaluation {
	var out AssociationEvaluation
	for _, c := range cases {
		d, _ := p.Assess(tenant, c.Evidence)
		yes := d.Outcome == AutomaticUse
		switch {
		case yes && c.Useful:
			out.TruePositive++
		case yes:
			out.FalsePositive++
		case c.Useful:
			out.FalseNegative++
		default:
			out.TrueNegative++
		}
	}
	return out
}

// CalibrateInferredPolicy is a finite offline baseline, not runtime training.
// Search convex weights at quarter increments for the frozen v1/v2 scorers and
// tenth increments for evidence-v3, plus observed score boundaries;
// maximize useful-edge recall subject to an EXPLICIT false-positive budget.
// Ties prefer fewer false positives then larger margin to the nearest score.
// No family identifiers, labels, names or sample counts enter runtime features.
func CalibrateInferredPolicy(tenant, id string, cases []LabeledAssociation, maxFalsePositive int) (InferredPolicy, AssociationEvaluation, error) {
	return CalibrateInferredPolicyVersion(tenant, id, InferredRelationshipVersion, cases, maxFalsePositive)
}

// CalibrateInferredPolicyVersion is the version-explicit calibration entry point.
// Runtime policy versions can change their evidence requirements (for example,
// frequency-v2 requires measured population noise and consumes scope conflicts),
// so an artifact must be selected with the same scorer that will execute it.
// The older CalibrateInferredPolicy wrapper remains frozen on v1 for its retained
// development/holdout regression.
func CalibrateInferredPolicyVersion(tenant, id, version string, cases []LabeledAssociation, maxFalsePositive int) (InferredPolicy, AssociationEvaluation, error) {
	if len(cases) < 2 || len(cases) > 4096 || maxFalsePositive < 0 {
		return InferredPolicy{}, AssociationEvaluation{}, ErrSearch
	}
	if !inferredPolicyVersion(version) {
		return InferredPolicy{}, AssociationEvaluation{}, ErrSearch
	}
	best := InferredPolicy{}
	var eval AssociationEvaluation
	bestMargin := -1.0
	divisions := 4
	if version == DirectInferredRelationshipVersion || version == ScopedDirectInferredRelationshipVersion {
		divisions = 10
	}
	for a := 0; a <= divisions; a++ {
		for b := 0; b <= divisions-a; b++ {
			for c := 0; c <= divisions-a-b; c++ {
				p := InferredPolicy{ID: id, Version: version, MinimumScore: 1, Weights: [4]float64{float64(a) / float64(divisions), float64(b) / float64(divisions), float64(c) / float64(divisions), float64(divisions-a-b-c) / float64(divisions)}}
				if p.Validate() != nil {
					return p, eval, ErrSearch
				}
				scores := []float64{0, 1}
				for _, row := range cases {
					if row.Evidence.Features == nil {
						return p, eval, ErrField
					}
					v, e := p.Score(*row.Evidence.Features)
					if e != nil {
						return p, eval, e
					}
					scores = append(scores, v)
				}
				sort.Float64s(scores)
				for i := 1; i < len(scores); i++ {
					if scores[i] == scores[i-1] {
						continue
					}
					p.MinimumScore = (scores[i] + scores[i-1]) / 2
					got := EvaluateInferredPolicy(tenant, p, cases)
					margin := (scores[i] - scores[i-1]) / 2
					if got.TruePositive == 0 || got.FalsePositive > maxFalsePositive {
						continue
					}
					if best.ID == "" || got.TruePositive > eval.TruePositive || got.TruePositive == eval.TruePositive && (got.FalsePositive < eval.FalsePositive || got.FalsePositive == eval.FalsePositive && margin > bestMargin) {
						best, eval, bestMargin = p, got, margin
					}
				}
			}
		}
	}
	if best.ID == "" {
		return best, eval, ErrNotReady
	}
	return best, eval, nil
}
