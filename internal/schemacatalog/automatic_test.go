package schemacatalog

import "testing"

func TestIdentityScopeAuthority(t *testing.T) {
	s := IdentityScope{ID: "principal", Tenant: "t", Members: []IdentityMember{{Collection: "a", Path: []string{"literal.dot"}, Type: "string"}, {Collection: "b", Path: []string{"id"}, Type: "string"}}}
	d := RelationDefinition{Left: RelationEndpoint{Collection: "a", Generation: 1}, Right: RelationEndpoint{Collection: "b", Generation: 1}, Pairs: []RelationPair{{Left: "x", Right: "y", Type: "string"}}}
	b := []RelationBinding{{Left: Reference{Path: []string{"literal.dot"}, Type: "string"}, Right: Reference{Path: []string{"id"}, Type: "string"}}}
	if ValidateIdentityScopes([]IdentityScope{s}) != nil {
		t.Fatal("valid scope rejected")
	}
	if id, e := MatchIdentityScope([]IdentityScope{s}, "t", d, b); e != nil || id != "principal" {
		t.Fatal(id, e)
	}
	if _, e := MatchIdentityScope([]IdentityScope{s}, "other", d, b); e == nil {
		t.Fatal("tenant grant leaked")
	}
	b[0].Left.Path = []string{"literal", "dot"}
	if _, e := MatchIdentityScope([]IdentityScope{s}, "t", d, b); e == nil {
		t.Fatal("literal path confused with traversal")
	}
	b[0].Left.Path = []string{"literal.dot"}
	s2 := s
	s2.ID = "ambiguous"
	if _, e := MatchIdentityScope([]IdentityScope{s, s2}, "t", d, b); e != ErrConflict {
		t.Fatal("overlapping scopes not surfaced", e)
	}
	d.Pairs[0].LeftTransform = &KeyTransform{}
	if _, e := MatchIdentityScope([]IdentityScope{s}, "t", d, b); e == nil {
		t.Fatal("unqualified transform granted")
	}
}
