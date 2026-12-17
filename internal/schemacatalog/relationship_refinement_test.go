package schemacatalog

import (
	"slices"
	"testing"
)

func refinementEvidence(distinct, multiplicity int64, pairs string) ExactRelationshipEvidence {
	p := ExactKeyPopulation{Records: 32, KeyedRecords: 32, DistinctKeys: distinct, MaxMultiplicity: multiplicity, MatchedRecords: 32}
	if multiplicity > 1 {
		p.DuplicateKeys = distinct
	}
	return ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: p, Right: p, MatchedDistinctKeys: distinct, JoinPairs: pairs, MaxMatchesPerLeft: multiplicity, MaxMatchesPerRight: multiplicity}
}

func TestCompareRefinement(t *testing.T) {
	base := refinementEvidence(8, 4, "128")
	for _, next := range []ExactRelationshipEvidence{refinementEvidence(16, 2, "64"), refinementEvidence(32, 1, "32")} {
		got := CompareRefinement(base, next)
		if !got.LeftImproved || !got.RightImproved || got.Executable || got.SemanticStatus != "scope_and_meaning_unverified" {
			t.Fatal(got)
		}
	}
	for _, tc := range []struct {
		name, reason string
		edit         func(*ExactRelationshipEvidence)
	}{
		{"missing_component", "keyed_population_changed", func(e *ExactRelationshipEvidence) {
			e.Left.KeyedRecords, e.Left.MatchedRecords, e.Left.DistinctKeys = 16, 16, 16
			e.Right.MatchedRecords, e.MatchedDistinctKeys, e.JoinPairs = 16, 16, "16"
		}},
		{"marginal_overlap_false_tuple", "source_matches_changed", func(e *ExactRelationshipEvidence) {
			e.Left.MatchedRecords, e.Right.MatchedRecords, e.MatchedDistinctKeys, e.JoinPairs = 8, 8, 8, "8"
		}},
		{"constant_status", "no_ambiguity_reduction", func(e *ExactRelationshipEvidence) { *e = base }},
		{"changed_population", "incomparable_evidence", func(e *ExactRelationshipEvidence) { e.Left.Records++ }},
		{"malformed_evidence", "incomparable_evidence", func(e *ExactRelationshipEvidence) { e.JoinPairs = "-1" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := refinementEvidence(32, 1, "32")
			tc.edit(&next)
			got := CompareRefinement(base, next)
			if got.LeftImproved || !slices.Contains(got.LeftReasons, tc.reason) || got.Executable {
				t.Fatal(got)
			}
		})
	}
	array := refinementEvidence(32, 1, "32")
	array.Algorithm = "exact_parent_key_memberships_v1"
	array.Left.KeyMemberships, array.Right.KeyMemberships = 32, 32
	array.Left.MatchedKeyMemberships, array.Right.MatchedKeyMemberships = 32, 32
	got := CompareRefinement(array, array)
	if !array.Valid() || got.LeftImproved || !slices.Contains(got.LeftReasons, "membership_inclusion_not_proven") {
		t.Fatal(got)
	}
}
