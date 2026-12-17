package schemacatalog

import (
	"jsonstorage/internal/jsonprofile"
	"testing"
)

func TestArrayKeyBindings(t *testing.T) {
	gen := func(col, raw string) (Generation, map[string]string) {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: col}, Slice: "current", Snapshot: "s"}, jsonprofile.DefaultLimits())
		if err := p.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		g := Generation{Revision: 1, Profile: p.Summary()}
		fields := map[string]string{}
		for _, f := range g.Profile.Fields {
			fields[f.Path] = f.ID
		}
		return g, fields
	}
	l, lf := gen("a", `{"groups":[{"account":"x","items":[{"id":"p"}],"other":[{"id":"q"}]}]}`)
	r, rf := gen("b", `[{"account":"x","id":"p"}]`)
	d := RelationDefinition{Left: RelationEndpoint{"a", 1}, Right: RelationEndpoint{"b", 1}, Pairs: []RelationPair{{Left: lf[`$["groups"][]["account"]`], Right: rf[`$[]["account"]`], Type: "string"}, {Left: lf[`$["groups"][]["items"][]["id"]`], Right: rf[`$[]["id"]`], Type: "string"}}}
	if _, err := BindRelation(d, l, r); err == nil {
		t.Fatal("implicit array flattening allowed")
	}
	d.KeyMode = ElementTupleV1
	b, err := BindRelation(d, l, r)
	if err != nil || len(b[1].Left.ArrayPaths) != 2 || len(b[1].Right.ArrayPaths) != 1 {
		t.Fatal(b, err)
	}
	approved := DeclaredRelation{Revision: 2, State: "approved", Definition: d, Bindings: b}
	if err := ValidateApproved(approved, l, r); err != nil {
		t.Fatal(err)
	}
	d.Pairs[0].Left = lf[`$["groups"][]["other"][]["id"]`]
	if _, err := BindRelation(d, l, r); err == nil {
		t.Fatal("sibling arrays crossed")
	}
	d.KeyMode = "guess"
	if d.Validate("t") == nil {
		t.Fatal("unknown mode accepted")
	}
}
