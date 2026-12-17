package schemafixture

import (
	"fmt"
	"slices"

	"jsonstorage/internal/jsonprofile"
)

// CheckFields compares production output with independently computed facts.
// The frozen corpus has fewer than 128 distinct values per field; sampled KMV
// calibration belongs to the separate cardinality gate, not this exact oracle.
func CheckFields(fields []jsonprofile.Field, records map[string]string, examples bool) error {
	want := Facts(records)
	if len(fields) != len(want) {
		return fmt.Errorf("field count got %d want %d", len(fields), len(want))
	}
	ids := map[string]bool{}
	paths := map[string]bool{}
	for _, f := range fields {
		w := want[f.Path]
		if w == nil || paths[f.Path] || f.ID == "" || ids[f.ID] {
			return fmt.Errorf("unexpected/duplicate field %q", f.Path)
		}
		ids[f.ID] = true
		paths[f.Path] = true
		if f.Documents != w.Documents || f.Occurrences != w.Occurrences || !slices.Equal(f.ArrayAncestors, w.Ancestors) || !counts(f.Types, w.Types) || !counts(f.Formats, w.Formats) || !counts(f.NumberKinds, w.Numbers) {
			return fmt.Errorf("structural fact mismatch at %s: got %+v want %+v", f.Path, f, w)
		}
		if len(w.Distinct) > 128 {
			return fmt.Errorf("oracle population exceeds unsampled gate at %s", f.Path)
		}
		if f.DistinctEstimate != float64(len(w.Distinct)) || !f.DistinctApproximate || f.Cardinality.Sampled || f.Cardinality.EligibleOccurrences != w.Eligible || f.Cardinality.InspectedOccurrences != w.Inspected || f.ValueCoverageComplete != (w.Eligible == w.Inspected) || f.Cardinality.Coverage != coverage(w.Eligible, w.Inspected) {
			return fmt.Errorf("population mismatch at %s", f.Path)
		}
		if examples {
			if err := CheckExamples(f.Examples, w); err != nil {
				return fmt.Errorf("%s: %w", f.Path, err)
			}
		} else if f.Examples != nil {
			return fmt.Errorf("public examples leaked at %s", f.Path)
		}
	}
	return nil
}

func counts(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
func coverage(eligible, inspected int64) string {
	switch {
	case eligible == 0:
		return "not_applicable"
	case inspected == 0:
		return "uninspected"
	case inspected < eligible:
		return "partial"
	default:
		return "complete"
	}
}

func CheckExamples(e *jsonprofile.ValueExamples, w *Fact) error {
	if e == nil || e.Capacity != 3 || e.MaxValueBytes != 128 || e.EligibleOccurrences != w.Eligible || e.InspectedOccurrences != w.ExampleInspected || e.Coverage != coverage(w.Eligible, w.ExampleInspected) || e.Truncated != (len(w.Examples) > 3) || len(e.JSON) != min(3, len(w.Examples)) {
		return fmt.Errorf("example bounds/population mismatch: %+v", e)
	}
	seen := map[string]bool{}
	for _, v := range e.JSON {
		if len(v) > 128 || !w.Examples[v] || seen[v] {
			return fmt.Errorf("example not a unique current original value")
		}
		seen[v] = true
	}
	return nil
}
