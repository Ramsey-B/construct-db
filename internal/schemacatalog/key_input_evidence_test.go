package schemacatalog

import (
	"strings"
	"testing"
)

func TestKeyInputEvidenceOracle(t *testing.T) {
	values := []string{"", "abc", "é", "a\x00b", "\xff", strings.Repeat("é", 2048), strings.Repeat("é", 2049)}
	for _, sep := range []string{":", "/", "|", "-", "_"} {
		values = append(values, sep, sep+"a", "a"+sep, "é"+sep+"β", "a"+sep+sep+"b", "a"+sep+"b"+sep)
	}
	for _, value := range values {
		e := KeyInputEvidence{Version: KeyInputEvidenceVersion, Invalid: KeyInputInvalidMask(value)}
		for _, op := range []string{SegmentKeyV1, DelimiterPrefixV1} {
			for _, sep := range []string{":", "/", "|", "-", "_"} {
				tr := KeyTransform{Operator: op, Separator: sep, Fields: []string{"input"}}
				_, err := tr.Evaluate([]*string{&value})
				if e.Allows(op, sep) != (err == nil) {
					t.Fatalf("mask disagrees with Evaluate: op=%s separator=%q value=%q", op, sep, value)
				}
				if op == SegmentKeyV1 {
					tr.Fields = []string{"missing", "input"}
					_, err = tr.Evaluate([]*string{nil, &value})
					if e.Allows(op, sep) != (err == nil) {
						t.Fatal("missing sibling hid invalid present input")
					}
				}
			}
		}
	}
	for _, e := range []*KeyInputEvidence{nil, {Version: "future"}, {Version: KeyInputEvidenceVersion, Invalid: -1}, {Version: KeyInputEvidenceVersion, Invalid: 1024}} {
		if e.Allows(SegmentKeyV1, ":") {
			t.Fatal("unknown evidence accepted")
		}
	}
	e := KeyInputEvidence{Version: KeyInputEvidenceVersion}
	if e.Allows("future", ":") || e.Allows(SegmentKeyV1, "") || e.Allows(SegmentKeyV1, ".") {
		t.Fatal("unknown operator contract accepted")
	}
}
