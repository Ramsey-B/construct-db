package schemacatalog

import (
	"jsonstorage/internal/jsonprofile"
	"math/big"
)

const RelationshipNoiseVersion = jsonprofile.PlaceholderNoiseVersion

// A versioned finite negative-evidence lexicon, not a complete semantic classifier.
// Keep normalization identical in the SQL adapter: ASCII whitespace and case.
func RelationshipNoiseTokens() []string {
	return jsonprofile.PlaceholderNoiseTokens()
}

func KnownRelationshipNoise(s string) bool {
	return jsonprofile.IsPlaceholderNoise(s)
}

// Counts cover matched keys at the same protected cut as the base evidence.
// Memberships count parent/key pairs, NOT duplicate array occurrences. No values
// leave the engine. Nil on old/unsupported evidence means unmeasured, not clean.
type RelationshipNoiseCounts struct {
	Version          string `json:"version"`
	DistinctKeys     int64  `json:"distinct_keys"`
	LeftMemberships  int64  `json:"left_memberships"`
	RightMemberships int64  `json:"right_memberships"`
	JoinPairs        string `json:"join_pairs"`
}

func (n RelationshipNoiseCounts) valid(e ExactRelationshipEvidence) bool {
	l, r := e.Left.MatchedRecords, e.Right.MatchedRecords
	if e.Algorithm == "exact_parent_key_memberships_v1" {
		l, r = e.Left.MatchedKeyMemberships, e.Right.MatchedKeyMemberships
	}
	if n.Version != RelationshipNoiseVersion || n.DistinctKeys < 0 || n.DistinctKeys > e.MatchedDistinctKeys || n.LeftMemberships < n.DistinctKeys || n.LeftMemberships > l || n.RightMemberships < n.DistinctKeys || n.RightMemberships > r || len(n.JoinPairs) > 39 {
		return false
	}
	p, ok := new(big.Int).SetString(n.JoinPairs, 10)
	total, tok := new(big.Int).SetString(e.JoinPairs, 10)
	if !ok || !tok || p.Sign() < 0 || p.String() != n.JoinPairs || p.Cmp(total) > 0 || p.Cmp(big.NewInt(n.LeftMemberships)) < 0 || p.Cmp(big.NewInt(n.RightMemberships)) < 0 || p.Cmp(new(big.Int).Mul(big.NewInt(n.LeftMemberships), big.NewInt(n.RightMemberships))) > 0 {
		return false
	}
	if n.DistinctKeys == 0 {
		return n.LeftMemberships == 0 && n.RightMemberships == 0 && p.Sign() == 0
	}
	if n.DistinctKeys == e.MatchedDistinctKeys {
		return n.LeftMemberships == l && n.RightMemberships == r && p.Cmp(total) == 0
	}
	// Every remaining matched key contributes at least one membership/pair.
	rest := e.MatchedDistinctKeys - n.DistinctKeys
	return l-n.LeftMemberships >= rest && r-n.RightMemberships >= rest && new(big.Int).Sub(total, p).Cmp(big.NewInt(rest)) >= 0
}

type RelationshipNoiseShares struct {
	Version         string  `json:"version"`
	Distinct        float64 `json:"distinct"`
	LeftMembership  float64 `json:"left_membership"`
	RightMembership float64 `json:"right_membership"`
	Pairs           float64 `json:"pairs"`
}

func (n RelationshipNoiseShares) Valid() bool {
	return n.Version == RelationshipNoiseVersion && unit(n.Distinct) && unit(n.LeftMembership) && unit(n.RightMembership) && unit(n.Pairs)
}

func noiseShares(e ExactRelationshipEvidence) *RelationshipNoiseShares {
	if e.KnownNoise == nil || !e.KnownNoise.valid(e) || e.MatchedDistinctKeys == 0 {
		return nil
	}
	n := e.KnownNoise
	l, r := e.Left.MatchedRecords, e.Right.MatchedRecords
	if e.Algorithm == "exact_parent_key_memberships_v1" {
		l, r = e.Left.MatchedKeyMemberships, e.Right.MatchedKeyMemberships
	}
	p, _ := new(big.Int).SetString(n.JoinPairs, 10)
	total, _ := new(big.Int).SetString(e.JoinPairs, 10)
	pairs, _ := new(big.Rat).SetFrac(p, total).Float64()
	return &RelationshipNoiseShares{Version: n.Version, Distinct: float64(n.DistinctKeys) / float64(e.MatchedDistinctKeys), LeftMembership: float64(n.LeftMemberships) / float64(l), RightMembership: float64(n.RightMemberships) / float64(r), Pairs: pairs}
}
