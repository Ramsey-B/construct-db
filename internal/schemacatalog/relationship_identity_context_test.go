package schemacatalog

import "testing"

func TestInferredIdentityContext(t *testing.T) {
	integer := inferenceFixture(t, []any{1, 2, 3}, []any{1, 2, 3}, false)
	bindings := []RelationBinding{{Left: Reference{Path: []string{"q"}, Type: "integer"}, Right: Reference{Path: []string{"q"}, Type: "integer"}}}
	scopes := []IdentityScope{{Tenant: "tenant", ID: "account-a-users", Members: []IdentityMember{{Collection: "left", Path: []string{"q"}, Type: "integer"}, {Collection: "right", Path: []string{"q"}, Type: "integer"}}}}
	if ValidateIdentityScopes(scopes) != nil {
		t.Fatal("fixture")
	}
	p := InferredPolicy{ID: "scope-test", Version: FrequencyInferredRelationshipVersion, Weights: [4]float64{0, 0.75, 0.25, 0}, MinimumScore: 0.3516666666666666}
	for _, tc := range []struct {
		name           string
		scopes         []IdentityScope
		tenant, status string
		usable         bool
	}{
		{"matching", scopes, "tenant", "compatible", true},
		{"tenant isolation", scopes, "different", "unknown", false},
		{"absent", nil, "tenant", "unknown", false},
		{"different namespaces", []IdentityScope{
			{Tenant: "tenant", ID: "account-a", Members: []IdentityMember{scopes[0].Members[0], {Collection: "unrelated", Path: []string{"q"}, Type: "integer"}}},
			{Tenant: "tenant", ID: "account-b", Members: []IdentityMember{scopes[0].Members[1], {Collection: "another", Path: []string{"q"}, Type: "integer"}}},
		}, "tenant", "conflict", false},
		{"ambiguous assertions", append(append([]IdentityScope{}, scopes...), IdentityScope{Tenant: "tenant", ID: "other", Members: scopes[0].Members}), "tenant", "conflict", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			context := AssessIdentityContext(tc.scopes, tc.tenant, integer.Definition, bindings)
			if !context.Valid() || context.Status != tc.status {
				t.Fatal(context)
			}
			e := integer
			f := *e.Features
			e.Features = &f
			f.IdentityContext = &context
			d, support := p.Assess("tenant", e)
			if (d.Outcome == AutomaticUse) != tc.usable || tc.usable && !support.Valid() {
				t.Fatal(d, support)
			}
		})
	}
	// Path and array ancestry are literal; a similarly named field is no grant.
	bindings[0].Left.Path = []string{"Q"}
	if got := AssessIdentityContext(scopes, "tenant", integer.Definition, bindings); got.Status != "unknown" {
		t.Fatal(got)
	}
	bindings[0].Left.Path = []string{"q"}
	bindings[0].Left.ArrayPaths = [][]string{{"members"}}
	if got := AssessIdentityContext(scopes, "tenant", integer.Definition, bindings); got.Status != "unknown" {
		t.Fatal(got)
	}
}
