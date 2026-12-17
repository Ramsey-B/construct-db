package schemacatalog

import "math/big"

// RelationshipMeasurement describes exact numeric evidence at captured sources,
// not confidence in business meaning. Nil ratios have an empty denominator.
type RelationshipMeasurement struct {
	Version                  string   `json:"version"`
	Status                   string   `json:"status"`
	Method                   string   `json:"method"`
	LeftSource               string   `json:"left_source"`
	RightSource              string   `json:"right_source"`
	LeftDistinctContainment  *float64 `json:"left_distinct_containment"`
	RightDistinctContainment *float64 `json:"right_distinct_containment"`
	LeftKeyedRecordCoverage  *float64 `json:"left_keyed_record_coverage"`
	RightKeyedRecordCoverage *float64 `json:"right_keyed_record_coverage"`
	LeftMembershipCoverage   *float64 `json:"left_membership_coverage"`
	RightMembershipCoverage  *float64 `json:"right_membership_coverage"`
	MatchedKeyMultiplicity   string   `json:"matched_key_multiplicity"`
	LargestKeyPairShare      *float64 `json:"largest_key_pair_share"`
	ConcentrationStatus      string   `json:"concentration_status"`
}

func MeasureExactRelationship(e ExactRelationshipEvidence, leftSource, rightSource string) (RelationshipMeasurement, error) {
	if !e.Valid() || leftSource == "" || rightSource == "" {
		return RelationshipMeasurement{}, ErrField
	}
	ratio := func(n, d int64) *float64 {
		if d == 0 {
			return nil
		}
		v := float64(n) / float64(d)
		return &v
	}
	out := RelationshipMeasurement{Version: "relationship-measurement-v2", Status: "exact", Method: e.Algorithm, LeftSource: leftSource, RightSource: rightSource,
		LeftDistinctContainment: ratio(e.MatchedDistinctKeys, e.Left.DistinctKeys), RightDistinctContainment: ratio(e.MatchedDistinctKeys, e.Right.DistinctKeys),
		LeftKeyedRecordCoverage: ratio(e.Left.MatchedRecords, e.Left.KeyedRecords), RightKeyedRecordCoverage: ratio(e.Right.MatchedRecords, e.Right.KeyedRecords), ConcentrationStatus: "not_measured"}
	out.LeftMembershipCoverage, out.RightMembershipCoverage = out.LeftKeyedRecordCoverage, out.RightKeyedRecordCoverage
	if e.Algorithm == "exact_parent_key_memberships_v1" {
		out.LeftMembershipCoverage = ratio(e.Left.MatchedKeyMemberships, e.Left.KeyMemberships)
		out.RightMembershipCoverage = ratio(e.Right.MatchedKeyMemberships, e.Right.KeyMemberships)
	}
	// This describes observed parent multiplicity PER KEY, not an entity role,
	// business meaning, or a requirement that either field be a unique ID. In
	// arrays, one parent can participate through several distinct keys.
	out.MatchedKeyMultiplicity = "one_to_one_per_key"
	switch {
	case e.MatchedDistinctKeys == 0:
		out.MatchedKeyMultiplicity = "no_matches"
	case e.MaxMatchesPerLeft > 1 && e.MaxMatchesPerRight > 1:
		// The two maxima may come from different keys. Do not imply that
		// any single key necessarily repeats on BOTH sides.
		out.MatchedKeyMultiplicity = "many_to_many_or_mixed_per_key"
	case e.MaxMatchesPerLeft > 1:
		out.MatchedKeyMultiplicity = "one_to_many_per_key"
	case e.MaxMatchesPerRight > 1:
		out.MatchedKeyMultiplicity = "many_to_one_per_key"
	}
	if e.MaxKeyJoinPairs != "" {
		out.ConcentrationStatus = "empty_population"
		if e.JoinPairs != "0" {
			largest, _ := new(big.Int).SetString(e.MaxKeyJoinPairs, 10)
			total, _ := new(big.Int).SetString(e.JoinPairs, 10)
			share, _ := new(big.Rat).SetFrac(largest, total).Float64()
			out.LargestKeyPairShare = &share
			out.ConcentrationStatus = "computed_from_exact_counts"
		}
	}
	return out, nil
}
