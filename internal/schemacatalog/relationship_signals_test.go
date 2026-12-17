package schemacatalog

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func signalFixture(t *testing.T, collection string, values []any, array bool) (jsonprofile.Summary, jsonprofile.Field, []jsonprofile.DiscoverySignature) {
	t.Helper()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}, Slice: "current", Snapshot: "fixture"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		if array {
			value = []any{value, value}
		}
		b, _ := json.Marshal(map[string]any{"x": value})
		if err := p.Observe(b); err != nil {
			t.Fatal(err)
		}
	}
	s := p.Summary()
	for _, f := range s.Fields {
		if f.Path == `$["x"]` && !array || f.Path == `$["x"][]` && array {
			return s, f, p.DiscoverySignatures()
		}
	}
	t.Fatal("fixture field missing")
	return s, jsonprofile.Field{}, nil
}

// This is a labeled diagnostic baseline, NOT the calibration/held-out gate.
// Candidate retrieval is intentionally broader than automatic-use decisions.
// Labels come from fixture semantics, never the scoring formula or field names.
func TestRelationshipEvidenceBaseline(t *testing.T) {
	opaque := func(n int) []any {
		out := make([]any, n)
		for i := range out {
			out[i] = fmt.Sprintf("private-owner:%03d", i)
		}
		return out
	}
	uuid := "c11a2c5e-45ad-4b1b-8429-6f63e43adb17"
	for _, tc := range []struct {
		name, label      string
		left, right      []any
		array, retrieved bool
	}{
		{"single opaque owner", "related", []any{"private-owner:000", "private-owner:000"}, opaque(32), false, true},
		{"single uuid owner", "related", []any{uuid, uuid}, []any{uuid}, false, true},
		{"array repeated owner", "related", []any{"private-owner:000", "private-owner:001"}, opaque(32), true, true},
		{"partial reference coverage", "related", opaque(16), opaque(12), false, true},
		// Retrieval now favors recall for small strings. This remains a labeled
		// false candidate, not a positive semantic label or an authorized edge.
		{"status coincidence", "unrelated", []any{"active", "active"}, []any{"active"}, false, true},
		{"boolean coincidence", "unrelated", []any{true, false}, []any{true, false}, false, false},
		{"date coincidence", "unrelated", []any{"2026-01-01"}, []any{"2026-01-01"}, false, false},
		{"placeholder coincidence", "unrelated", []any{"00000000-0000-0000-0000-000000000000"}, []any{"00000000-0000-0000-0000-000000000000"}, false, false},
		{"float coincidence", "unrelated", []any{1.25}, []any{1.25}, false, false},
		// Identical high-cardinality strings can still name unrelated things.
		{"reused code namespace", "unrelated", opaque(32), opaque(32), false, true},
		{"shared placeholder contamination", "unrelated", []any{uuid, "00000000-0000-0000-0000-000000000000"}, []any{"f11a2c5e-45ad-4b1b-8429-6f63e43adb17", "00000000-0000-0000-0000-000000000000"}, false, true},
		{"small opaque populations", "related", []any{"private-owner:000"}, []any{"private-owner:000"}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, lf, ls := signalFixture(t, "left", tc.left, tc.array)
			r, rf, rs := signalFixture(t, "right", tc.right, false)
			retrieved := false
			var score float64
			if len(ls) == 1 && len(rs) == 1 {
				o, err := CompareDiscovery(ls[0], rs[0])
				if err != nil {
					t.Fatal(err)
				}
				retrieved = ls[0].ProbeEligible() && rs[0].GlobalEligible() && o.Matched > 0
				s, err := DescribeRelationship(l, lf, r, rf, o)
				if err != nil {
					t.Fatal(err)
				}
				if s.Left.ArrayValued != tc.array || s.Left.RecordsProfiled != int64(len(tc.left)) || s.Left.Documents != int64(len(tc.left)) {
					t.Fatal(s)
				}
				wantOccurrences := len(tc.left)
				if tc.array {
					wantOccurrences *= 2
				}
				if s.Left.Occurrences != int64(wantOccurrences) {
					t.Fatal("lost array occurrence distinction", s)
				}
				b, _ := json.Marshal(s)
				for _, secret := range []string{"private-owner:", uuid, `"hashes"`, `"examples"`} {
					if strings.Contains(string(b), secret) {
						t.Fatal("private evidence leaked", string(b))
					}
				}
				w, _ := WeightDiscovery(o)
				score = w.Score
			}
			if retrieved != tc.retrieved {
				t.Fatalf("label=%s retrieved=%v want=%v", tc.label, retrieved, tc.retrieved)
			}
			t.Logf("label=%s candidate=%v legacy_score=%.6f", tc.label, retrieved, score)
		})
	}
}

func TestRelationshipSignalsUnknownAndInvalid(t *testing.T) {
	l, lf, _ := signalFixture(t, "left", []any{"private-owner"}, false)
	r, rf, _ := signalFixture(t, "right", []any{"private-owner"}, false)
	a := jsonprofile.DiscoverySignature{FieldID: lf.ID, Kind: "string", Hashes: []uint64{100}}
	b := jsonprofile.DiscoverySignature{FieldID: rf.ID, Kind: "string", Hashes: []uint64{1, 2}, Sampled: true}
	o, err := CompareDiscovery(a, b)
	if err != nil {
		t.Fatal(err)
	}
	s, err := DescribeRelationship(l, lf, r, rf, o)
	if err != nil || s.LeftContainment != nil || s.RightContainment == nil || *s.RightContainment != 0 || s.OverlapBasis != "common_sketch_sample" {
		t.Fatal(s, err)
	}
	o.Sampled = false
	o.LeftDistinct = 1
	o.RightDistinct = 1
	o.Matched = 1
	o.LeftContainment = math.NaN() // never trust externally supplied ratios
	s, err = DescribeRelationship(l, lf, r, rf, o)
	if err != nil || *s.LeftContainment != 1 || *s.RightContainment != 1 {
		t.Fatal(s, err)
	}
	r.Source.TenantID = "different"
	if _, err = DescribeRelationship(l, lf, r, rf, o); err == nil {
		t.Fatal("cross tenant")
	}
	r.Source.TenantID = "tenant"
	lf.DistinctEstimate = math.Inf(1)
	if _, err = DescribeRelationship(l, lf, r, rf, o); err == nil {
		t.Fatal("invalid population")
	}
}
