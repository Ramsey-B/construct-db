package schemacatalog

import (
	"encoding/json"
	"math/big"

	"jsonstorage/internal/jsonprofile"
)

// ExactRelationshipFromDomains reuses PRIVATE whole-population profiler evidence,
// never examples or sketches. Before publishing current evidence, the caller must
// bind both generations to fresh observed or protected source identities. Metadata
// arithmetic itself does not read files or require a retention pin.
// A complete set alone does not reveal frequencies or array
// parent correlations: ambiguous distributions deliberately fall back to scanning.
// Algorithm names describe the resulting grouped-key/membership counts, not the
// execution engine. No raw domain values are included in the returned evidence.
func ExactRelationshipFromDomains(d RelationDefinition, left, right Generation) (ExactRelationshipEvidence, bool) {
	if len(d.Pairs) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil ||
		(d.KeyMode != "" && d.KeyMode != ElementTupleV1) ||
		left.Require(left.Profile.Source) != nil || right.Require(right.Profile.Source) != nil {
		return ExactRelationshipEvidence{}, false
	}
	if _, err := BindRelation(d, left, right); err != nil {
		return ExactRelationshipEvidence{}, false
	}
	l, ok := exactDomainPopulation(left, d.Pairs[0].Left, d.Pairs[0].Type)
	if !ok {
		return ExactRelationshipEvidence{}, false
	}
	r, ok := exactDomainPopulation(right, d.Pairs[0].Right, d.Pairs[0].Type)
	if !ok {
		return ExactRelationshipEvidence{}, false
	}
	e := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: l.population, Right: r.population}
	if d.KeyMode == ElementTupleV1 {
		e.Algorithm = "exact_parent_key_memberships_v1"
	}
	if d.Pairs[0].Type == "string" {
		e.KnownNoise = &RelationshipNoiseCounts{Version: RelationshipNoiseVersion}
	}
	pairs, largest, noisePairs := new(big.Int), new(big.Int), new(big.Int)
	for key, ln := range l.frequencies {
		rn := r.frequencies[key]
		if rn == 0 {
			continue
		}
		e.MatchedDistinctKeys++
		e.Left.MatchedKeyMemberships += ln
		e.Right.MatchedKeyMemberships += rn
		product := new(big.Int).Mul(big.NewInt(ln), big.NewInt(rn))
		pairs.Add(pairs, product)
		if product.Cmp(largest) > 0 {
			largest.Set(product)
		}
		e.MaxMatchesPerLeft = max(e.MaxMatchesPerLeft, rn)
		e.MaxMatchesPerRight = max(e.MaxMatchesPerRight, ln)
		if e.KnownNoise != nil {
			var text string
			if json.Unmarshal([]byte(key), &text) != nil {
				return ExactRelationshipEvidence{}, false
			}
			if KnownRelationshipNoise(text) {
				e.KnownNoise.DistinctKeys++
				e.KnownNoise.LeftMemberships += ln
				e.KnownNoise.RightMemberships += rn
				noisePairs.Add(noisePairs, product)
			}
		}
	}
	e.JoinPairs, e.MaxKeyJoinPairs = pairs.String(), largest.String()
	if e.KnownNoise != nil {
		e.KnownNoise.JoinPairs = noisePairs.String()
	}
	for i, p := range []*ExactKeyPopulation{&e.Left, &e.Right} {
		p.MatchedRecords = p.MatchedKeyMemberships
		oneParent := l.oneParent
		if i == 1 {
			oneParent = r.oneParent
		}
		if oneParent && p.MatchedRecords > 0 {
			p.MatchedRecords = 1
		}
		if d.KeyMode == "" {
			p.KeyMemberships, p.MatchedKeyMemberships = 0, 0
		}
	}
	if !e.Valid() {
		return ExactRelationshipEvidence{}, false
	}
	return e, true
}

type exactDomainCounts struct {
	population  ExactKeyPopulation
	frequencies map[string]int64
	oneParent   bool
}

func exactDomainPopulation(g Generation, id, typ string) (exactDomainCounts, bool) {
	bad := exactDomainCounts{}
	if !g.Profile.Complete || g.Profile.RecordsSeen != g.Profile.RecordsProfiled || g.Profile.RecordsSeen < 1 || (typ != "string" && typ != "integer") {
		return bad, false
	}
	var f jsonprofile.Field
	for _, field := range g.Profile.Fields {
		if field.ID == id {
			f = field
			break
		}
	}
	if f.Domain == nil || f.Domain.Kind != typ || !f.ValueCoverageComplete || f.Cardinality.Coverage != "complete" || f.ValidateDomain() != nil {
		return bad, false
	}
	kind := typ
	if kind == "integer" {
		kind = "number"
	}
	n := f.Types[kind]
	// Older domain evidence could omit a long scalar while retaining shorter
	// values. Independent inspection counters prove that *every* eligible value
	// fit the private value budget; sample contents are never used as frequencies.
	if f.Examples == nil || f.Examples.Algorithm != jsonprofile.ExampleAlgorithm ||
		f.Examples.Coverage != "complete" || f.Examples.EligibleOccurrences != n || f.Examples.InspectedOccurrences != n {
		return bad, false
	}
	if n < 1 || f.Documents < 1 || f.Documents > g.Profile.RecordsSeen || f.Occurrences < n || f.Types["null"] != f.Occurrences-n {
		return bad, false
	}
	for k, count := range f.Types {
		if count < 0 || (k != kind && k != "null" && count != 0) {
			return bad, false
		}
	}
	array := len(f.ArrayAncestors) > 0
	distinct := int64(len(f.Domain.JSON))
	frequency := int64(1)
	oneParent := array && f.Documents == 1
	var keyed int64
	switch {
	case oneParent:
		keyed = 1 // Every non-null value belongs to the same known parent.
	case array && distinct == 1 && f.Types["null"] == 0:
		keyed, frequency = f.Documents, f.Documents // Deduplicate repeated elements.
	case !array && f.Occurrences == f.Documents && distinct == 1:
		keyed, frequency = n, n
	case !array && f.Occurrences == f.Documents && distinct == n:
		keyed = n // Each scalar key occurs once, even with missing/null parents.
	default:
		return bad, false // Set membership does not establish arbitrary frequencies.
	}
	if distinct > n || frequency < 1 {
		return bad, false
	}
	p := ExactKeyPopulation{Records: g.Profile.RecordsSeen, KeyedRecords: keyed, DistinctKeys: distinct, MaxMultiplicity: frequency, KeyMemberships: distinct * frequency}
	if frequency > 1 {
		p.DuplicateKeys = distinct
	}
	out := exactDomainCounts{population: p, frequencies: map[string]int64{}, oneParent: oneParent}
	for _, key := range f.Domain.JSON {
		out.frequencies[key] = frequency
	}
	return out, true
}
