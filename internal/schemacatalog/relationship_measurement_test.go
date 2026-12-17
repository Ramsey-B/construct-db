package schemacatalog

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRelationshipMeasurementIsRoleAgnostic(t *testing.T) {
	// Two shared categories, repeated on both sides. Neither field is an ID,
	// unique target, or foreign-key constraint. Statistics still describe it.
	e := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1",
		Left:                ExactKeyPopulation{Records: 4, KeyedRecords: 4, DistinctKeys: 2, DuplicateKeys: 2, MaxMultiplicity: 2, MatchedRecords: 4},
		Right:               ExactKeyPopulation{Records: 6, KeyedRecords: 6, DistinctKeys: 2, DuplicateKeys: 2, MaxMultiplicity: 3, MatchedRecords: 6},
		MatchedDistinctKeys: 2, JoinPairs: "12", MaxKeyJoinPairs: "6", MaxMatchesPerLeft: 3, MaxMatchesPerRight: 2}
	m, err := MeasureExactRelationship(e, "left-cut", "right-cut")
	if err != nil || m.Version != "relationship-measurement-v2" || m.MatchedKeyMultiplicity != "many_to_many_or_mixed_per_key" || m.LargestKeyPairShare == nil || *m.LargestKeyPairShare != 0.5 || *m.LeftDistinctContainment != 1 || *m.RightMembershipCoverage != 1 {
		t.Fatal(m, err)
	}
	// Older cached evidence is usable, but no concentration is manufactured.
	e.MaxKeyJoinPairs = ""
	m, err = MeasureExactRelationship(e, "left-cut", "right-cut")
	if err != nil || m.ConcentrationStatus != "not_measured" || m.LargestKeyPairShare != nil {
		t.Fatal(m, err)
	}
	raw, _ := json.Marshal(m)
	if !strings.Contains(string(raw), `"largest_key_pair_share":null`) {
		t.Fatal(string(raw))
	}
	for _, bad := range []string{"-1", "01", "1e2", "7.0", "13", "5", "999999999999999999999999999999999999999999"} {
		e.MaxKeyJoinPairs = bad
		if e.Valid() {
			t.Fatal("invalid concentration accepted", bad)
		}
	}
}

func TestRelationshipMeasurementConcentrationIsNotAnIdentityGate(t *testing.T) {
	// One owner referenced by many devices is legitimately concentrated. Do
	// not classify this as noise based solely on a concentration of one.
	e := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1",
		Left:                ExactKeyPopulation{Records: 100, KeyedRecords: 100, DistinctKeys: 1, DuplicateKeys: 1, MaxMultiplicity: 100, MatchedRecords: 100},
		Right:               ExactKeyPopulation{Records: 1, KeyedRecords: 1, DistinctKeys: 1, MaxMultiplicity: 1, MatchedRecords: 1},
		MatchedDistinctKeys: 1, JoinPairs: "100", MaxKeyJoinPairs: "100", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 100}
	m, err := MeasureExactRelationship(e, "l", "r")
	if err != nil || m.MatchedKeyMultiplicity != "many_to_one_per_key" || m.LargestKeyPairShare == nil || *m.LargestKeyPairShare != 1 {
		t.Fatal(m, err)
	}
	e = ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", JoinPairs: "0", MaxKeyJoinPairs: "0"}
	m, err = MeasureExactRelationship(e, "l", "r")
	if err != nil || m.ConcentrationStatus != "empty_population" || m.LargestKeyPairShare != nil || m.MatchedKeyMultiplicity != "no_matches" {
		t.Fatal(m, err)
	}
}
