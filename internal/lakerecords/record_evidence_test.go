package lakerecords

import (
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestRecordEvidenceDetectsOnlyActualAmbiguity(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "r", Snapshot: "1"}
	for _, tc := range []struct {
		name     string
		raw      string
		complete bool
		reason   string
	}{
		{"nested", `{"a":{"b":1},"items":[{"id":"x"},{"id":"y"}]}`, true, ""},
		{"same_key_different_objects", `{"a":{"id":1},"b":{"id":2}}`, true, ""},
		{"root_duplicate", `{"id":1,"id":2}`, false, "duplicate_object_keys"},
		{"nested_duplicate", `{"a":[{"id":1,"id":2}]}`, false, "duplicate_object_keys"},
		{"escaped_duplicate", `{"a":1,"\u0061":2}`, false, "duplicate_object_keys"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := recordEvidence([]byte(tc.raw), source, jsonprofile.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			var got recordEvidenceDocument
			if json.Unmarshal(encoded, &got) != nil || got.Version != RecordEvidenceVersion || got.Source != source || got.Complete != tc.complete {
				t.Fatalf("unexpected evidence: %s", encoded)
			}
			if tc.reason == "" && len(got.Reasons) != 0 || tc.reason != "" && (len(got.Reasons) != 1 || got.Reasons[0] != tc.reason) {
				t.Fatalf("unexpected reasons: %v", got.Reasons)
			}
		})
	}
}

func TestRecordEvidenceFailsClosedOnParserBudgets(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "r", Snapshot: "1"}
	for name, tc := range map[string]struct {
		raw    string
		mutate func(*jsonprofile.Limits)
		reason string
	}{
		"tokens": {`{"a":1,"b":2}`, func(l *jsonprofile.Limits) { l.Tokens = 2 }, "token_budget"},
		"depth":  {strings.Repeat(`{"a":`, 4) + `1` + strings.Repeat(`}`, 4), func(l *jsonprofile.Limits) { l.Depth = 2 }, "depth_budget"},
	} {
		t.Run(name, func(t *testing.T) {
			limits := jsonprofile.DefaultLimits()
			tc.mutate(&limits)
			encoded, err := recordEvidence([]byte(tc.raw), source, limits)
			if err != nil {
				t.Fatal(err)
			}
			var got recordEvidenceDocument
			if json.Unmarshal(encoded, &got) != nil || got.Complete || len(got.Reasons) != 1 || got.Reasons[0] != tc.reason {
				t.Fatalf("unexpected evidence: %s", encoded)
			}
		})
	}
}
