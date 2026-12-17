package schemacatalog

import (
	"math"

	"jsonstorage/internal/jsonprofile"
)

// RelationshipSignals separates measured population evidence from the legacy
// ranking score. It is value-free, not a calibrated probability or join policy.
// Computing it uses existing profiles only: no data reads or inference calls.
type RelationshipSignals struct {
	Version          string                 `json:"version"`
	Left             RelationshipPopulation `json:"left"`
	Right            RelationshipPopulation `json:"right"`
	OverlapBasis     string                 `json:"overlap_basis"`
	MatchedDistinct  int                    `json:"matched_distinct"`
	LeftContainment  *float64               `json:"left_containment"`
	RightContainment *float64               `json:"right_containment"`
	Unassessed       []string               `json:"unassessed"`
}

type RelationshipPopulation struct {
	RecordsProfiled     int64   `json:"records_profiled"`
	Documents           int64   `json:"documents_with_field"`
	Occurrences         int64   `json:"field_occurrences"`
	InspectedScalars    int64   `json:"inspected_scalar_occurrences"`
	DistinctEstimate    float64 `json:"distinct_estimate"`
	DistinctApproximate bool    `json:"distinct_approximate"`
	Coverage            string  `json:"scalar_coverage"`
	ArrayValued         bool    `json:"within_array"`
	StringOccurrences   int64   `json:"string_occurrences"`
	UUIDOccurrences     int64   `json:"uuid_shaped_occurrences"`
	TemporalOccurrences int64   `json:"temporal_string_occurrences"`
}

func relationshipPopulation(p jsonprofile.Summary, f jsonprofile.Field) (RelationshipPopulation, error) {
	out := RelationshipPopulation{
		RecordsProfiled: p.RecordsProfiled, Documents: f.Documents,
		Occurrences: f.Occurrences, InspectedScalars: f.Cardinality.InspectedOccurrences,
		DistinctEstimate: f.DistinctEstimate, DistinctApproximate: f.DistinctApproximate,
		Coverage: f.Cardinality.Coverage, ArrayValued: len(f.ArrayAncestors) > 0,
		StringOccurrences: f.Types["string"], UUIDOccurrences: f.Formats["uuid-shaped"],
		TemporalOccurrences: f.Formats["iso-date"] + f.Formats["rfc3339-date-time"],
	}
	if f.ID == "" || out.RecordsProfiled < 0 || out.Documents < 0 || out.Documents > out.RecordsProfiled ||
		out.Occurrences < out.Documents || out.InspectedScalars < 0 || out.InspectedScalars > out.Occurrences ||
		out.StringOccurrences < 0 || out.StringOccurrences > out.Occurrences ||
		out.UUIDOccurrences < 0 || out.UUIDOccurrences > out.StringOccurrences ||
		out.TemporalOccurrences < 0 || out.TemporalOccurrences > out.StringOccurrences ||
		out.DistinctEstimate < 0 || math.IsNaN(out.DistinctEstimate) || math.IsInf(out.DistinctEstimate, 0) {
		return RelationshipPopulation{}, ErrField
	}
	return out, nil
}

// DescribeRelationship preserves directional containment and exposes an empty
// common sample as null, not evidence of zero overlap. Scalar counts, especially
// beneath arrays, do not establish unique parent keys or join multiplicity.
func DescribeRelationship(left jsonprofile.Summary, lf jsonprofile.Field, right jsonprofile.Summary, rf jsonprofile.Field, overlap Overlap) (RelationshipSignals, error) {
	out := RelationshipSignals{Version: "relationship-signals-v1", OverlapBasis: "complete_signature_sets",
		MatchedDistinct: overlap.Matched,
		Unassessed:      []string{"business_meaning", "account_scope", "parent_key_uniqueness", "join_multiplicity"}}
	if left.Source.TenantID == "" || left.Source.TenantID != right.Source.TenantID {
		return RelationshipSignals{}, ErrField
	}
	// Validate bounded observed counts; do not use the heuristic score here.
	if _, err := WeightDiscovery(overlap); err != nil {
		return RelationshipSignals{}, err
	}
	var err error
	if out.Left, err = relationshipPopulation(left, lf); err != nil {
		return RelationshipSignals{}, err
	}
	if out.Right, err = relationshipPopulation(right, rf); err != nil {
		return RelationshipSignals{}, err
	}
	if overlap.Sampled {
		out.OverlapBasis = "common_sketch_sample"
	}
	if overlap.LeftDistinct > 0 {
		v := float64(overlap.Matched) / float64(overlap.LeftDistinct)
		out.LeftContainment = &v
	}
	if overlap.RightDistinct > 0 {
		v := float64(overlap.Matched) / float64(overlap.RightDistinct)
		out.RightContainment = &v
	}
	return out, nil
}
