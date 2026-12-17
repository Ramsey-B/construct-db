package schemacatalog

import (
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestRangeContributionsExactPrefix(t *testing.T) {
	u := []SourceUnit{{strings.Repeat("1", 64), UnitDigest("a"), 5, 50}, {strings.Repeat("2", 64), UnitDigest("b"), 7, 70}}
	p, err := NewRangeContributions(u)
	if err != nil {
		t.Fatal(err)
	}
	build := func(p *RangeContributions, n int) RangeBuild {
		return RangeBuild{Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}}, Inventory: p.Inventory(), Units: n}
	}
	b := build(p, 2)
	w := RangeWork{Unit: 1, Contributions: p}
	want, err := RangeAggregateSource(b, w)
	if err != nil {
		t.Fatal(err)
	}
	// Caller mutation cannot change an existing membership proof.
	u[1].Version = UnitDigest("replacement")
	p2, _ := NewRangeContributions(u)
	if p2.Inventory() == p.Inventory() {
		t.Fatal("changed suffix preserved whole inventory")
	}
	got, _ := RangeAggregateSource(build(p2, 2), RangeWork{Unit: 1, Contributions: p2})
	if got != want {
		t.Fatal("unchanged prefix was invalidated")
	}
	if _, err = RangeAggregateSource(b, RangeWork{Unit: 1, Contributions: p2}); err == nil {
		t.Fatal("wrong inventory accepted")
	}
	u[0].MaxRecords++
	p3, _ := NewRangeContributions(u)
	got, _ = RangeAggregateSource(build(p3, 2), RangeWork{Unit: 1, Contributions: p3})
	if got == want {
		t.Fatal("record bound not in proof")
	}
	u[0].MaxBytes++
	p4, _ := NewRangeContributions(u)
	if p4.Inventory() == p3.Inventory() {
		t.Fatal("byte bound not in proof")
	}
	deleted, _ := NewRangeContributions(u[1:])
	got, _ = RangeAggregateSource(build(deleted, 1), RangeWork{Unit: 1, Contributions: deleted})
	if got == want {
		t.Fatal("deleted prefix still matches")
	}
	for _, bad := range [][]SourceUnit{{u[1], u[0]}, {u[0], u[0]}, {{"bad", UnitDigest("a"), 1, 1}}} {
		if _, err = NewRangeContributions(bad); err == nil {
			t.Fatal("invalid membership accepted")
		}
	}
}
