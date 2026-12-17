package schemacatalog

// RefinementComparison describes measured changes, never business meaning or
// execution authority. In particular, fewer matches alone is not an improvement.
type RefinementComparison struct {
	Policy         string   `json:"policy"`
	LeftImproved   bool     `json:"left_to_right_improved"`
	RightImproved  bool     `json:"right_to_left_improved"`
	LeftReasons    []string `json:"left_reasons"`
	RightReasons   []string `json:"right_reasons"`
	SemanticStatus string   `json:"semantic_status"`
	Executable     bool     `json:"executable"`
}

// CompareRefinement requires evidence for the SAME source vector and a strict
// extension of the original tuple. The orchestrator enforces those preconditions.
// Counts cannot certify which array associations survived a refinement: that
// needs a baseline-membership inclusion proof, so array improvements stay unknown.
func CompareRefinement(base, next ExactRelationshipEvidence) RefinementComparison {
	out := RefinementComparison{Policy: "compound_refinement_v1", SemanticStatus: "scope_and_meaning_unverified"}
	if !base.Valid() || !next.Valid() || base.Algorithm != next.Algorithm || base.Left.Records != next.Left.Records || base.Right.Records != next.Right.Records {
		out.LeftReasons, out.RightReasons = []string{"incomparable_evidence"}, []string{"incomparable_evidence"}
		return out
	}
	if base.Algorithm != "exact_grouped_keys_v1" {
		out.LeftReasons, out.RightReasons = []string{"membership_inclusion_not_proven"}, []string{"membership_inclusion_not_proven"}
		return out
	}
	reasons := func(from, to, oldFrom, oldTo ExactKeyPopulation, max, oldMax int64) []string {
		r := []string{}
		// Adding constraints on unchanged scalar records can only remove matched
		// parents, so equal counts establish preservation, not just equal ratios.
		if from.KeyedRecords != oldFrom.KeyedRecords || to.KeyedRecords != oldTo.KeyedRecords {
			r = append(r, "keyed_population_changed")
		}
		if from.MatchedRecords != oldFrom.MatchedRecords {
			r = append(r, "source_matches_changed")
		}
		if next.MatchedDistinctKeys < 8 {
			r = append(r, "insufficient_distinct_support")
		}
		// Splitting one duplicate bucket into several duplicate buckets may raise
		// DuplicateKeys while lowering ambiguity. Use distinctness + worst fanout.
		if to.DistinctKeys <= oldTo.DistinctKeys || max >= oldMax {
			r = append(r, "no_ambiguity_reduction")
		}
		return r
	}
	out.LeftReasons = reasons(next.Left, next.Right, base.Left, base.Right, next.MaxMatchesPerLeft, base.MaxMatchesPerLeft)
	out.RightReasons = reasons(next.Right, next.Left, base.Right, base.Left, next.MaxMatchesPerRight, base.MaxMatchesPerRight)
	out.LeftImproved, out.RightImproved = len(out.LeftReasons) == 0, len(out.RightReasons) == 0
	return out
}
