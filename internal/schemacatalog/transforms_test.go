package schemacatalog

import (
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSegmentKeyContract(t *testing.T) {
	tr := KeyTransform{Operator: SegmentKeyV1, Fields: []string{"vendor", "product", "version"}, Separator: ":", Prefix: "tag:", Suffix: ":end"}
	ptr := func(s string) *string { return &s }
	for _, tt := range []struct {
		values []*string
		want   *string
		bad    bool
	}{
		{[]*string{ptr("a"), ptr("b"), ptr("1")}, ptr("tag:a:b:1:end"), false},
		{[]*string{ptr("Ä"), ptr(""), ptr("1")}, ptr("tag:Ä::1:end"), false},
		{[]*string{nil, ptr("b"), ptr("1")}, nil, false},
		{[]*string{nil, ptr("b:c"), ptr("1")}, nil, true},
		{[]*string{ptr("a"), ptr("b\x00"), ptr("1")}, nil, true},
		{[]*string{ptr(strings.Repeat("é", 2049)), ptr("b"), ptr("1")}, nil, true},
		{[]*string{ptr("a")}, nil, true},
	} {
		got, e := tr.Evaluate(tt.values)
		if (e != nil) != tt.bad || !tt.bad && ((got == nil) != (tt.want == nil) || got != nil && *got != *tt.want) {
			t.Fatal(got, e, tt)
		}
	}
	for _, name := range []string{"join_segments_v2", "sql", "", "cpe"} {
		tr.Operator = name
		if tr.Validate() == nil {
			t.Fatal(name)
		}
	}
}

func TestDelimiterPrefixContract(t *testing.T) {
	id := strings.Repeat("a", 64)
	tr := KeyTransform{Operator: DelimiterPrefixV1, Fields: []string{id}, Separator: "-"}
	value := "ATP-001"
	got, err := tr.Evaluate([]*string{&value})
	if err != nil || got == nil || *got != "ATP" {
		t.Fatal(got, err)
	}
	for _, value := range []string{"ATP", "-ATP", "ATP-"} {
		if got, err = tr.Evaluate([]*string{&value}); err == nil || got != nil {
			t.Fatal("accepted ambiguous prefix", value, got, err)
		}
	}
	if (KeyTransform{Operator: DelimiterPrefixV1, Fields: []string{id, strings.Repeat("b", 64)}, Separator: "-"}).Validate() == nil ||
		(KeyTransform{Operator: DelimiterPrefixV1, Fields: []string{id}, Separator: "-", Prefix: "x"}).Validate() == nil {
		t.Fatal("accepted unsupported prefix expression")
	}
}

func TestConstructedBindingAuthority(t *testing.T) {
	gen := func(col, raw string) Generation {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: col}, Snapshot: "s", Slice: "current"}, jsonprofile.DefaultLimits())
		p.Observe([]byte(raw))
		return Generation{Revision: 1, Profile: p.Summary()}
	}
	l, r := gen("left", `{"a":"x","b":"y"}`), gen("right", `{"id":"x:y"}`)
	id := func(g Generation, path string) string {
		for _, f := range g.Profile.Fields {
			if f.Path == path {
				return f.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	tr := &KeyTransform{Operator: SegmentKeyV1, Fields: []string{id(l, `$["a"]`), id(l, `$["b"]`)}, Separator: ":"}
	d := RelationDefinition{Left: RelationEndpoint{"left", 1}, Right: RelationEndpoint{"right", 1}, Pairs: []RelationPair{{Right: id(r, `$["id"]`), Type: "string", LeftTransform: tr}}}
	bindings, e := BindRelation(d, l, r)
	if e != nil || len(bindings[0].LeftInputs) != 2 {
		t.Fatal(bindings, e)
	}
	approved := DeclaredRelation{ID: "r", Revision: 2, State: "approved", Definition: d, Bindings: bindings, Actor: "host"}
	if e = ValidateApproved(approved, l, r); e != nil {
		t.Fatal(e)
	}
	tr.Prefix = "changed"
	if ValidateApproved(approved, l, r) == nil {
		t.Fatal("transform parameters escaped approval binding")
	}
	tr.Prefix = ""
	for _, raw := range []string{`{"a":"x","b":42}`, `{"a":"x","b":["y"]}`, `{"a":"x"}`} {
		if ValidateApproved(approved, gen("left", raw), r) == nil {
			t.Fatal("input drift accepted", raw)
		}
	}
}
