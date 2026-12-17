package schemacatalog

import (
	"bytes"
	"testing"
)

func TestArrayMembershipAssessment(t *testing.T) {
	e := ExactRelationshipEvidence{Algorithm: "exact_parent_key_memberships_v1", Left: ExactKeyPopulation{Records: 11, KeyedRecords: 8, KeyMemberships: 16, DistinctKeys: 8, DuplicateKeys: 8, MaxMultiplicity: 2, MatchedRecords: 8, MatchedKeyMemberships: 16}, Right: ExactKeyPopulation{Records: 8, KeyedRecords: 8, KeyMemberships: 8, DistinctKeys: 8, MaxMultiplicity: 1, MatchedRecords: 8, MatchedKeyMemberships: 8}, MatchedDistinctKeys: 8, JoinPairs: "16", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 2}
	if !e.Valid() || !AssessReference(e).LeftToRight || AssessReference(e).RightToLeft {
		t.Fatal(e, AssessReference(e))
	}
	// All parents match something, but one membership remains unresolved.
	e.Left.DistinctKeys = 9
	e.Left.DuplicateKeys = 7
	e.Left.MatchedKeyMemberships = 15
	e.JoinPairs = "15"
	if !e.Valid() || AssessReference(e).LeftToRight {
		t.Fatal("partial matches authorized", e, AssessReference(e))
	}
	for _, mutate := range []func(*ExactRelationshipEvidence){
		func(e *ExactRelationshipEvidence) { e.Left.KeyMemberships = 7 },
		func(e *ExactRelationshipEvidence) { e.Left.MatchedKeyMemberships = 17 },
		func(e *ExactRelationshipEvidence) { e.Left.MaxMultiplicity = 9 },
		func(e *ExactRelationshipEvidence) { e.Left.MatchedRecords = 0 },
		func(e *ExactRelationshipEvidence) { e.Algorithm = "exact_grouped_keys_v1" },
	} {
		c := e
		mutate(&c)
		if c.Valid() {
			t.Fatal("invalid evidence accepted", c)
		}
	}
}

func TestArrayIdentityGrantAndCacheSeparation(t *testing.T) {
	s := []IdentityScope{{Tenant: "t", ID: "users", Members: []IdentityMember{{Collection: "devices", ArrayPaths: [][]string{{"Device", "Users"}}, Path: []string{"id"}, Type: "string"}, {Collection: "users", Path: []string{"id"}, Type: "string"}}}}
	d := RelationDefinition{KeyMode: ElementTupleV1, Pairs: []RelationPair{{Left: "l", Right: "r", Type: "string"}}, Left: RelationEndpoint{Collection: "devices", Generation: 1}, Right: RelationEndpoint{Collection: "users", Generation: 1}}
	b := []RelationBinding{{Left: Reference{ArrayPaths: [][]string{{"Device", "Users"}}, Path: []string{"id"}, Type: "string"}, Right: Reference{Path: []string{"id"}, Type: "string"}}}
	if ValidateIdentityScopes(s) != nil {
		t.Fatal("grant refused")
	}
	if _, err := MatchIdentityScope(s, "t", d, b); err != nil {
		t.Fatal(err)
	}
	b[0].Left.ArrayPaths = nil
	if _, err := MatchIdentityScope(s, "t", d, b); err == nil {
		t.Fatal("array grant authorized root id")
	}
	b[0].Left.ArrayPaths = [][]string{{"Device.Users"}}
	if _, err := MatchIdentityScope(s, "t", d, b); err == nil {
		t.Fatal("literal dot confused with traversal")
	}
	s[0].Members[0].ArrayPaths = [][]string{nil}
	if ValidateIdentityScopes(s) == nil {
		t.Fatal("null array scope accepted")
	}
	id := workIdentity()
	scalar, _ := id.Encode()
	id.KeyMode = ElementTupleV1
	array, _ := id.Encode()
	if bytes.Equal(scalar, array) {
		t.Fatal("scalar evidence could authorize array semantics")
	}
}
