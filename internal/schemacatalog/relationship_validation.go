package schemacatalog

import "math/big"

// Parent counts never count repeated array occurrences. Element-mode membership
// counts separately count distinct (parent, complete non-null key tuple) pairs.
type ExactKeyPopulation struct {
	KeyMemberships        int64 `json:"key_memberships,omitempty"`
	MatchedKeyMemberships int64 `json:"matched_key_memberships,omitempty"`
	Records               int64 `json:"records"`
	KeyedRecords          int64 `json:"keyed_records"`
	DistinctKeys          int64 `json:"distinct_keys"`
	DuplicateKeys         int64 `json:"duplicate_keys"`
	MaxMultiplicity       int64 `json:"max_multiplicity"`
	MatchedRecords        int64 `json:"matched_records"`
}

type ExactRelationshipEvidence struct {
	KnownNoise          *RelationshipNoiseCounts `json:"known_noise,omitempty"`
	Algorithm           string                   `json:"algorithm"`
	Left                ExactKeyPopulation       `json:"left"`
	Right               ExactKeyPopulation       `json:"right"`
	MatchedDistinctKeys int64                    `json:"matched_distinct_keys"`
	JoinPairs           string                   `json:"join_pairs"`                   // Element mode counts (left parent, right parent, key), not distinct parent pairs.
	MaxKeyJoinPairs     string                   `json:"max_key_join_pairs,omitempty"` // Optional on older cached evidence; largest one-key contribution, not all parent-pair fanout.
	MaxMatchesPerLeft   int64                    `json:"max_matches_per_left"`
	MaxMatchesPerRight  int64                    `json:"max_matches_per_right"`
}

// A structural assessment is an input to host authority, not authority itself.
// Neither complete overlap nor uniqueness resolves reused IDs across accounts.
type ReferenceAssessment struct {
	Policy         string   `json:"policy"`
	LeftToRight    bool     `json:"left_to_right"`
	RightToLeft    bool     `json:"right_to_left"`
	LeftReasons    []string `json:"left_reasons"`
	RightReasons   []string `json:"right_reasons"`
	SemanticStatus string   `json:"semantic_status"`
	Executable     bool     `json:"executable"`
}

func AssessReference(e ExactRelationshipEvidence) ReferenceAssessment {
	policy := "complete_nonnull_unique_reference_v1"
	if e.Algorithm == "exact_parent_key_memberships_v1" {
		policy = "complete_membership_unique_reference_v1"
	}
	if !e.Valid() {
		return ReferenceAssessment{Policy: policy, LeftReasons: []string{"invalid_evidence"}, RightReasons: []string{"invalid_evidence"}, SemanticStatus: "scope_and_meaning_unverified"}
	}
	reasons := func(from, to ExactKeyPopulation) []string {
		out := []string{}
		if from.KeyedRecords == 0 {
			out = append(out, "no_source_keys")
		}
		if e.MatchedDistinctKeys < 8 {
			out = append(out, "insufficient_distinct_support")
		}
		unmatched := from.MatchedRecords != from.KeyedRecords
		if e.Algorithm == "exact_parent_key_memberships_v1" {
			unmatched = from.MatchedKeyMemberships != from.KeyMemberships
		}
		if unmatched {
			out = append(out, "unmatched_source_keys")
		}
		if to.DuplicateKeys != 0 {
			out = append(out, "reference_keys_not_unique")
		}
		return out
	}
	l, r := reasons(e.Left, e.Right), reasons(e.Right, e.Left)
	return ReferenceAssessment{Policy: policy, LeftToRight: len(l) == 0, RightToLeft: len(r) == 0, LeftReasons: l, RightReasons: r, SemanticStatus: "scope_and_meaning_unverified"}
}

// Validate adapter evidence before it can influence a policy decision.
func (e ExactRelationshipEvidence) Valid() bool {
	if e.KnownNoise != nil && !e.KnownNoise.valid(e) {
		return false
	}
	if e.Algorithm == "exact_parent_key_memberships_v1" {
		return e.validMemberships()
	}
	if e.Algorithm != "exact_grouped_keys_v1" || e.MatchedDistinctKeys < 0 || e.MaxMatchesPerLeft < 0 || e.MaxMatchesPerRight < 0 || len(e.JoinPairs) == 0 || len(e.JoinPairs) > 39 {
		return false
	}
	for _, c := range e.JoinPairs {
		if c < '0' || c > '9' {
			return false
		}
	}
	pairs, ok := new(big.Int).SetString(e.JoinPairs, 10)
	if !ok || pairs.String() != e.JoinPairs {
		return false
	}
	if e.MaxKeyJoinPairs != "" {
		largest, valid := new(big.Int).SetString(e.MaxKeyJoinPairs, 10)
		if !valid || len(e.MaxKeyJoinPairs) > 39 || largest.Sign() < 0 || largest.String() != e.MaxKeyJoinPairs || largest.Cmp(pairs) > 0 {
			return false
		}
		if new(big.Int).Mul(new(big.Int).Set(largest), big.NewInt(e.MatchedDistinctKeys)).Cmp(pairs) < 0 ||
			largest.Cmp(big.NewInt(e.MaxMatchesPerLeft)) < 0 || largest.Cmp(big.NewInt(e.MaxMatchesPerRight)) < 0 ||
			largest.Cmp(new(big.Int).Mul(big.NewInt(e.MaxMatchesPerLeft), big.NewInt(e.MaxMatchesPerRight))) > 0 {
			return false
		}
	}
	for _, p := range []ExactKeyPopulation{e.Left, e.Right} {
		if p.KeyMemberships != 0 || p.MatchedKeyMemberships != 0 {
			return false
		}
		if p.Records < 0 || p.KeyedRecords < 0 || p.KeyedRecords > p.Records || p.DistinctKeys < 0 || p.DistinctKeys > p.KeyedRecords || p.DuplicateKeys < 0 || p.DuplicateKeys > p.DistinctKeys || p.DuplicateKeys > p.KeyedRecords-p.DistinctKeys || p.MaxMultiplicity < 0 || p.MaxMultiplicity > p.KeyedRecords || p.MatchedRecords < 0 || p.MatchedRecords > p.KeyedRecords || e.MatchedDistinctKeys > p.DistinctKeys || e.MatchedDistinctKeys > p.MatchedRecords {
			return false
		}
		// If every observed distinct key is in the intersection, every keyed
		// row (or, after membership conversion, every parent/key membership)
		// must also be matched. Reject internally contradictory adapter output.
		if e.MatchedDistinctKeys > 0 && e.MatchedDistinctKeys == p.DistinctKeys && p.MatchedRecords != p.KeyedRecords {
			return false
		}
	}
	if e.MaxMatchesPerLeft > e.Right.MaxMultiplicity || e.MaxMatchesPerRight > e.Left.MaxMultiplicity {
		return false
	}
	upper := new(big.Int).Mul(big.NewInt(e.Left.KeyedRecords), big.NewInt(e.Right.KeyedRecords))
	if pairs.Cmp(upper) > 0 || pairs.Cmp(big.NewInt(e.Left.MatchedRecords)) < 0 || pairs.Cmp(big.NewInt(e.Right.MatchedRecords)) < 0 {
		return false
	}
	if e.MatchedDistinctKeys == 0 {
		return pairs.Sign() == 0 && e.Left.MatchedRecords == 0 && e.Right.MatchedRecords == 0 && e.MaxMatchesPerLeft == 0 && e.MaxMatchesPerRight == 0
	}
	return pairs.Sign() > 0 && e.MaxMatchesPerLeft > 0 && e.MaxMatchesPerRight > 0
}

// In element mode one parent may contribute many distinct complete tuples.
// Repeated elements of that parent are one membership, not target ambiguity.
func (e ExactRelationshipEvidence) validMemberships() bool {
	copy := e
	copy.Algorithm = "exact_grouped_keys_v1"
	for _, p := range []*ExactKeyPopulation{&copy.Left, &copy.Right} {
		if p.Records < 0 || p.KeyedRecords < 0 || p.KeyedRecords > p.Records || p.KeyMemberships < p.KeyedRecords || p.MatchedRecords < 0 || p.MatchedRecords > p.KeyedRecords || p.MatchedKeyMemberships < p.MatchedRecords || p.MaxMultiplicity > p.KeyedRecords {
			return false
		}
		if (p.KeyedRecords == 0) != (p.KeyMemberships == 0) || (p.MatchedRecords == 0) != (p.MatchedKeyMemberships == 0) {
			return false
		}
		if p.MatchedKeyMemberships == p.KeyMemberships && p.MatchedRecords != p.KeyedRecords {
			return false
		}
		p.Records, p.KeyedRecords, p.MatchedRecords = p.KeyMemberships, p.KeyMemberships, p.MatchedKeyMemberships
		p.KeyMemberships, p.MatchedKeyMemberships = 0, 0
	}
	return copy.Valid()
}
