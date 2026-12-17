package schemacatalog

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestCompoundSuggestionsBoundedPrivateAndNameIndependent(t *testing.T) {
	base := RelationDefinition{Left: RelationEndpoint{Collection: "left", Generation: 1}, Right: RelationEndpoint{Collection: "right", Generation: 2}, Pairs: []RelationPair{{Left: "seed", Right: "anchor", Type: "string"}}}
	field := func(id string, hashes []uint64) CompoundField {
		return CompoundField{Field: jsonprofile.Field{ID: id, Path: "unrelated label", Types: map[string]int64{"string": 32}}, Signature: jsonprofile.DiscoverySignature{FieldID: id, Kind: "string", Hashes: hashes}}
	}
	l := []CompoundField{field("opaque-z", []uint64{10, 20}), field("opaque-a", []uint64{30, 40}), field("trap", []uint64{1, 2, 3, 4, 5, 6, 7, 8})}
	r := []CompoundField{field("foreign-y", []uint64{30, 40}), field("foreign-b", []uint64{10, 20}), field("unrelated", []uint64{1, 2, 3, 4, 5, 6, 7, 8})}
	out, err := SuggestCompound("t", base, l, r, 32, 32)
	if err != nil || out.Truncated || len(out.Extensions) != 7 || out.EligibleComponents != 3 || out.Components[0].Pair.Left != "opaque-a" || out.Components[0].Pair.Right != "foreign-y" {
		t.Fatal(out, err)
	}
	b, _ := json.Marshal(out)
	if strings.Contains(string(b), "hashes") || strings.Contains(string(b), "unrelated label") {
		t.Fatal("private evidence exposed", string(b))
	}
	l[0], l[2] = l[2], l[0]
	r[0], r[1] = r[1], r[0]
	again, err := SuggestCompound("t", base, l, r, 32, 32)
	if err != nil || !reflect.DeepEqual(out, again) {
		t.Fatal("nondeterministic", again, err)
	}
	r = append(r, field("alias", []uint64{10, 20}))
	out, err = SuggestCompound("t", base, l, r, 32, 32)
	if err != nil || !out.Truncated || out.EligibleComponents != 4 || len(out.Components) != 3 {
		t.Fatal(out, err)
	}
	for _, ext := range out.Extensions {
		d := base
		d.Pairs = append(append([]RelationPair{}, base.Pairs...), ext...)
		if d.Validate("t") != nil {
			t.Fatal("conflicting extension", ext)
		}
	}
	if _, err = SuggestCompound("t", base, make([]CompoundField, 65), r, 32, 32); err == nil {
		t.Fatal("unbounded metadata")
	}
	base.KeyMode = ElementTupleV1
	if _, err = SuggestCompound("t", base, l, r, 32, 32); err == nil {
		t.Fatal("implicit array search")
	}
	base.KeyMode = ""
	l[0].Signature.Hashes = nil
	if _, err = SuggestCompound("t", base, l, r, 32, 32); err == nil {
		t.Fatal("corrupt signature")
	}
}

func TestCompoundMetadataCeilingAndEmpty(t *testing.T) {
	base := RelationDefinition{Left: RelationEndpoint{Collection: "a", Generation: 1}, Right: RelationEndpoint{Collection: "b", Generation: 1}, Pairs: []RelationPair{{Left: "id", Right: "id", Type: "string"}}}
	page, err := SuggestCompound("t", base, nil, nil, 0, 0)
	b, _ := json.Marshal(page)
	if err != nil || len(page.Extensions) != 0 || strings.Contains(string(b), "null") {
		t.Fatal(string(b), err)
	}
	var fields []CompoundField
	for i := 0; i < 64; i++ {
		id := fmt.Sprint("f", i)
		fields = append(fields, CompoundField{Field: jsonprofile.Field{ID: id, Types: map[string]int64{"string": 32}}, Signature: jsonprofile.DiscoverySignature{FieldID: id, Kind: "string", Hashes: []uint64{1, 2}}})
	}
	page, err = SuggestCompound("t", base, fields, fields, 32, 32)
	if err != nil || !page.Truncated || page.EligibleComponents != 4096 || len(page.Components) != 3 || len(page.Extensions) > 7 {
		t.Fatal(page, err)
	}
}

func TestCompoundSuggestionsPreferContextAndExcludeNoisyKinds(t *testing.T) {
	base := RelationDefinition{Left: RelationEndpoint{Collection: "left", Generation: 1}, Right: RelationEndpoint{Collection: "right", Generation: 1}, Pairs: []RelationPair{{Left: "seed", Right: "anchor", Type: "string"}}}
	field := func(id, context string, hashes []uint64, exclusion string) CompoundField {
		return CompoundField{
			Field:      jsonprofile.Field{ID: id, Types: map[string]int64{"string": 100}},
			Signature:  jsonprofile.DiscoverySignature{FieldID: id, Kind: "string", Hashes: hashes, StandaloneExclusion: exclusion},
			ContextKey: context,
		}
	}
	left := []CompoundField{
		field("decoy-left", "", []uint64{1, 2}, ""),
		field("owner-left", "account-role", []uint64{10, 20, 30}, ""),
		field("date-left", "", []uint64{40, 50, 60, 70}, "date_time"),
	}
	right := []CompoundField{
		field("decoy-right", "", []uint64{1, 2}, ""),
		field("owner-right", "account-role", []uint64{10, 20, 30}, ""),
		field("date-right", "", []uint64{40, 50, 60, 70}, "date_time"),
	}
	out, err := SuggestCompound("t", base, left, right, 100, 100)
	if err != nil || out.EligibleComponents != 2 || len(out.Components) != 2 {
		t.Fatal(out, err)
	}
	if got := out.Components[0].Pair; got.Left != "owner-left" || got.Right != "owner-right" {
		t.Fatal("compatible scope context did not lead compound hypotheses", out)
	}
	for _, component := range out.Components {
		if strings.Contains(component.Pair.Left, "date") || strings.Contains(component.Pair.Right, "date") {
			t.Fatal("date-like field became a compound relationship component", out)
		}
	}
}

func TestCompoundSuggestionsReserveNameIndependentRank(t *testing.T) {
	base := RelationDefinition{Left: RelationEndpoint{Collection: "left", Generation: 1}, Right: RelationEndpoint{Collection: "right", Generation: 1}, Pairs: []RelationPair{{Left: "seed", Right: "anchor", Type: "string"}}}
	field := func(id, context string, documents int64, hashes ...uint64) CompoundField {
		return CompoundField{
			Field:      jsonprofile.Field{ID: id, Types: map[string]int64{"string": documents}},
			Signature:  jsonprofile.DiscoverySignature{FieldID: id, Kind: "string", Hashes: hashes},
			ContextKey: context,
		}
	}
	left := []CompoundField{
		field("context-a-left", "role-a", 2, 10, 11),
		field("context-b-left", "role-b", 2, 20, 21),
		field("context-c-left", "role-c", 2, 30, 31),
		field("context-d-left", "role-d", 2, 40, 41),
		field("tenant-scope-left", "tenant-scope", 100, 100, 101, 102, 103, 104, 105, 106, 107),
	}
	right := []CompoundField{
		field("context-a-right", "role-a", 2, 10, 11),
		field("context-b-right", "role-b", 2, 20, 21),
		field("context-c-right", "role-c", 2, 30, 31),
		field("context-d-right", "role-d", 2, 40, 41),
		// Deliberately different semantic leaf context: values and population,
		// not literal field-name agreement, nominate this component.
		field("billing-account-right", "billing-account", 100, 100, 101, 102, 103, 104, 105, 106, 107),
	}
	out, err := SuggestCompound("t", base, left, right, 100, 100)
	if err != nil || !out.Truncated || out.EligibleComponents != 5 || len(out.Components) != 3 {
		t.Fatal(out, err)
	}
	found := false
	for _, component := range out.Components {
		found = found || component.Pair.Left == "tenant-scope-left" && component.Pair.Right == "billing-account-right"
	}
	if !found {
		t.Fatal("differently named full-population component was crowded out by contextual sparse fields", out)
	}
}
