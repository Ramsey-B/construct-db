package schemacatalog

import (
	"math"
	"sort"
	"testing"
)

func TestRelationshipWeight(t *testing.T) {
	for _, tt := range []struct {
		name                 string
		left, right, matched int
		sampled              bool
		want                 float64
	}{
		{"no matches", 16, 32, 0, false, 0},
		{"empty common domain", 0, 32, 0, true, 0},
		{"weak vocabulary", 8, 8, 8, false, 1.0 / 3},
		{"larger distinct population", 64, 64, 64, false, .8},
		{"foreign key subset", 16, 128, 16, false, .5},
		{"subset reversed", 128, 16, 16, false, .5},
		{"partial overlap", 64, 64, 32, false, 1.0 / 3},
		{"sparse high cardinality", 128, 128, 8, false, 1.0 / 48},
		{"sample discount", 64, 64, 64, true, .6},
		{"sample sparse support", 1, 127, 1, true, .75 / 17},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o := Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: tt.left, RightDistinct: tt.right, Matched: tt.matched, Sampled: tt.sampled,
				LeftContainment: math.NaN(), RightContainment: math.Inf(1)}
			w, err := WeightDiscovery(o)
			if err != nil || w.Algorithm != RelationshipWeightVersion || math.IsNaN(w.Score) || math.Abs(w.Score-tt.want) > 1e-12 || w.Score != w.Containment*w.Support*w.Sampling {
				t.Fatal(w, err, "want", tt.want)
			}
		})
	}
	for _, o := range []Overlap{
		{Algorithm: "unknown"},
		{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: -1},
		{Algorithm: "kmv-sha256-64-common-cutoff-v1", RightDistinct: 129},
		{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: 8, RightDistinct: 16, Matched: 9},
	} {
		if _, err := WeightDiscovery(o); err == nil {
			t.Fatal("invalid evidence accepted", o)
		}
	}
}

func TestRelationshipWeightMonotonicity(t *testing.T) {
	previous := 0.0
	for n := 1; n <= 128; n++ {
		o := Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: n, RightDistinct: n, Matched: n}
		w, err := WeightDiscovery(o)
		if err != nil || w.Score <= previous || w.Score > 1 {
			t.Fatal("more distinct support did not improve weight", n, w, err)
		}
		previous = w.Score
		prev := 0.0
		for m := 1; m <= n; m++ {
			o.Matched = m
			w, err = WeightDiscovery(o)
			if err != nil || w.Score <= prev {
				t.Fatal("more overlap did not improve weight", n, m, w, err)
			}
			prev = w.Score
			o.Sampled = true
			sampled, _ := WeightDiscovery(o)
			if sampled.Score >= w.Score {
				t.Fatal("sampling manufactured confidence", sampled, w)
			}
			o.Sampled = false
		}
	}
}

func TestRelationshipWeightedOrder(t *testing.T) {
	makeCandidate := func(col, field string, l, r, m int) RelationshipCandidate {
		o := Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: l, RightDistinct: r, Matched: m}
		w, _ := WeightDiscovery(o)
		return RelationshipCandidate{State: "proposed", Right: RelationshipField{Collection: col, FieldID: field}, Evidence: o, Weight: w}
	}
	// Raw match count favors noisy (80), but 64 completely contained values
	// beat 80/128 overlap. Equal weights have stable, metadata-only tie breaks.
	cs := []RelationshipCandidate{makeCandidate("noisy", "f", 128, 128, 80), makeCandidate("small", "f", 128, 8, 8), makeCandidate("strong", "b", 128, 64, 64), makeCandidate("strong", "a", 128, 64, 64)}
	sort.Slice(cs, func(i, j int) bool { return PreferRelationship(cs[i], cs[j]) })
	for i, want := range []string{"strong/a", "strong/b", "noisy/f", "small/f"} {
		if cs[i].Right.Collection+"/"+cs[i].Right.FieldID != want || cs[i].Executable {
			t.Fatal("weight ordering or authority changed", cs)
		}
	}
}
