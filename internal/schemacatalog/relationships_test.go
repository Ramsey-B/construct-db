package schemacatalog

import (
	"jsonstorage/internal/jsonprofile"
	"testing"
)

func TestDiscoveryCommonCutoff(t *testing.T) {
	sig := func(from, to uint64, sampled bool) jsonprofile.DiscoverySignature {
		s := jsonprofile.DiscoverySignature{FieldID: "f", Kind: "string", Sampled: sampled}
		for i := from; i <= to; i++ {
			s.Hashes = append(s.Hashes, i)
		}
		return s
	}
	for _, tt := range []struct {
		name                 string
		a, b                 jsonprofile.DiscoverySignature
		left, right, matched int
		sampled              bool
	}{
		{"full", sig(1, 16, false), sig(9, 24, false), 16, 16, 8, false},
		{"different cutoffs", sig(1, 16, true), sig(9, 24, true), 15, 7, 7, true},
		{"one full", sig(1, 16, false), sig(9, 24, true), 16, 15, 8, true},
		{"no intersection", sig(1, 16, false), sig(30, 45, false), 16, 16, 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			o, e := CompareDiscovery(tt.a, tt.b)
			if e != nil || o.LeftDistinct != tt.left || o.RightDistinct != tt.right || o.Matched != tt.matched || o.Sampled != tt.sampled {
				t.Fatal(o, e)
			}
			if o.LeftContainment != float64(tt.matched)/float64(tt.left) || o.RightContainment != float64(tt.matched)/float64(tt.right) {
				t.Fatal("biased ratio", o)
			}
			if o.EnoughSupport != (tt.left >= 8 && tt.right >= 8 && tt.matched >= 8) {
				t.Fatal("unsupported confidence", o)
			}
		})
	}
	a, b := sig(1, 16, false), sig(1, 16, false)
	b.Kind = "integer"
	if _, e := CompareDiscovery(a, b); e == nil {
		t.Fatal("cross-type match")
	}
	b = a
	b.Hashes = nil
	if _, e := CompareDiscovery(a, b); e == nil {
		t.Fatal("invalid sketch")
	}
}
