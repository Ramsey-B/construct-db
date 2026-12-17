package schemacatalog

import "testing"

func TestReferenceAssessment(t *testing.T) {
	base := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: ExactKeyPopulation{Records: 18, KeyedRecords: 16, DistinctKeys: 8, DuplicateKeys: 8, MaxMultiplicity: 2, MatchedRecords: 16}, Right: ExactKeyPopulation{Records: 10, KeyedRecords: 8, DistinctKeys: 8, MaxMultiplicity: 1, MatchedRecords: 8}, MatchedDistinctKeys: 8, JoinPairs: "16", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 2}
	if !base.Valid() {
		t.Fatal("valid reference evidence rejected")
	}
	contradictory := base
	contradictory.Left.MatchedRecords--
	if contradictory.Valid() {
		t.Fatal("all distinct keys matched while a keyed row remained unmatched")
	}
	for _, tt := range []struct {
		name        string
		mutate      func(*ExactRelationshipEvidence)
		left, right bool
	}{
		{"nullable many to one", func(*ExactRelationshipEvidence) {}, true, false},
		{"unmatched", func(e *ExactRelationshipEvidence) { e.Left.MatchedRecords-- }, false, false},
		{"duplicate target", func(e *ExactRelationshipEvidence) { e.Right.DuplicateKeys = 1 }, false, false},
		{"weak support", func(e *ExactRelationshipEvidence) { e.MatchedDistinctKeys = 2 }, false, false},
		{"empty", func(e *ExactRelationshipEvidence) { *e = ExactRelationshipEvidence{} }, false, false},
		{"reverse", func(e *ExactRelationshipEvidence) {
			e.Left, e.Right = e.Right, e.Left
			e.MaxMatchesPerLeft, e.MaxMatchesPerRight = e.MaxMatchesPerRight, e.MaxMatchesPerLeft
		}, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := base
			tt.mutate(&e)
			a := AssessReference(e)
			if a.LeftToRight != tt.left || a.RightToLeft != tt.right || a.Executable || a.SemanticStatus != "scope_and_meaning_unverified" {
				t.Fatal(a)
			}
		})
	}
}
