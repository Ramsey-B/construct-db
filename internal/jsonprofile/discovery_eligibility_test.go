package jsonprofile

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestDiscoverySmallPopulationsAndNoise(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		values                  []any
		present, probe, indexed bool
		exclusion               string
	}{
		{"opaque owner", []any{"acct:one"}, true, true, true, ""},
		{"uuid owner", []any{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}, true, true, true, ""},
		{"integer owner", []any{42}, true, true, false, ""},
		{"status", []any{"active"}, true, true, true, ""},
		{"boolean", []any{true, false}, false, false, false, ""},
		{"float", []any{1.25, 2.5}, false, false, false, ""},
		{"mixed", []any{42, "42"}, false, false, false, ""},
		{"boolean string", []any{"true", "false"}, true, false, false, "boolean_like"},
		{"date", []any{"2026-01-01", "2026-01-02"}, true, false, false, "date_time"},
		{"timestamp", []any{"2026-01-01T00:00:00Z"}, true, false, false, "date_time"},
		{"empty", []any{""}, true, false, false, "placeholder"},
		{"nil uuid", []any{"00000000-0000-0000-0000-000000000000"}, true, false, false, "placeholder"},
		{"max uuid uppercase", []any{"FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF"}, true, false, false, "placeholder"},
		{"boolean string uppercase", []any{"TRUE", "FALSE"}, true, false, false, "boolean_like"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := New(Source{Collection: Collection{"t", "c"}, Slice: "s", Snapshot: "1"}, DefaultLimits())
			for i := 0; i < 20; i++ {
				b, _ := json.Marshal(map[string]any{"x": tc.values[i%len(tc.values)]})
				if err := p.Observe(b); err != nil {
					t.Fatal(err)
				}
			}
			s := p.DiscoverySignatures()
			if (len(s) > 0) != tc.present {
				t.Fatal(s)
			}
			if tc.present && (len(s) != 1 || s[0].ProbeEligible() != tc.probe || s[0].GlobalEligible() != tc.indexed || s[0].StandaloneExclusion != tc.exclusion) {
				t.Fatal(s)
			}
			e, _ := p.Evidence("")
			b, err := e.EncodePrivate()
			if err != nil {
				t.Fatal(err)
			}
			restored, err := DecodeEvidence(b)
			if err != nil || !reflect.DeepEqual(s, restored.DiscoverySignatures()) {
				t.Fatal("restart", err)
			}
		})
	}
}

func BenchmarkDiscoverySignatures(b *testing.B) {
	p, _ := New(Source{Collection: Collection{"t", "c"}, Slice: "s", Snapshot: "1"}, DefaultLimits())
	for i := 0; i < 1000; i++ {
		doc, _ := json.Marshal(map[string]any{"id": i, "owner": "c11a2c5e-45ad-4b1b-8429-6f63e43adb17", "status": "active", "time": "2026-01-01"})
		if err := p.Observe(doc); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.DiscoverySignatures()
	}
}

func TestDiscoveryHintsMergeAndReplacement(t *testing.T) {
	a := evidenceLeaf(t, "a", DefaultLimits(), `{"x":"00000000-0000-0000-0000-000000000000"}`)
	b := evidenceLeaf(t, "a", DefaultLimits(), `{"x":"c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}`)
	a.p.source.Snapshot = "a"
	b.p.source.Snapshot = "b"
	source := a.p.source
	source.Snapshot = "published"
	merged, err := MergeLeafSources(source, "a", []*Evidence{a, b})
	if err != nil {
		t.Fatal(err)
	}
	s := merged.DiscoverySignatures()
	if len(s) != 1 || !s[0].GlobalEligible() || len(s[0].Hashes) != 2 {
		t.Fatal(s)
	}
	// Replacing the real-ID slice with a placeholder slice must not retain its
	// old format-based enrollment. This is live-slice replacement, not subtraction.
	c := evidenceLeaf(t, "a", DefaultLimits(), `{"x":"00000000-0000-0000-0000-000000000000"}`)
	c.p.source.Snapshot = "c"
	merged, err = MergeLeafSources(source, "a", []*Evidence{a, c})
	if err != nil {
		t.Fatal(err)
	}
	s = merged.DiscoverySignatures()
	if len(s) != 1 || s[0].ProbeEligible() || s[0].StandaloneExclusion != "placeholder" {
		t.Fatal(s)
	}
}
