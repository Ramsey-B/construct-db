package metanav

import (
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSemanticFingerprintIgnoresRecordAndCardinalityChurn(t *testing.T) {
	base := []jsonprofile.Field{{
		ID: "opaque-a", Path: `$["customer_id"]`, Documents: 10, Occurrences: 10,
		Types: map[string]int64{"string": 10}, Formats: map[string]int64{"uuid": 10},
		DistinctEstimate: 10, Cardinality: jsonprofile.Cardinality{Retained: 10},
	}}
	changedStats := []jsonprofile.Field{{
		ID: "opaque-b", Path: `$["customer_id"]`, Documents: 1_000_000, Occurrences: 2_000_000,
		Types: map[string]int64{"string": 2_000_000}, Formats: map[string]int64{"uuid": 2_000_000},
		DistinctEstimate: 999_999, Cardinality: jsonprofile.Cardinality{Retained: 1024, Sampled: true},
	}}
	a, err := SemanticFingerprint("orders", base)
	if err != nil {
		t.Fatal(err)
	}
	b, err := SemanticFingerprint("orders", changedStats)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("record/cardinality-only change caused semantic work")
	}
	changedStats[0].Formats = map[string]int64{"email": 2_000_000}
	c, err := SemanticFingerprint("orders", changedStats)
	if err != nil {
		t.Fatal(err)
	}
	if c == a {
		t.Fatal("meaningful format change was not detected")
	}
}
