package jsonprofile

// Cardinality describes the population behind DistinctEstimate, not an exact
// query result or a uniqueness/key guarantee. Nulls and containers are excluded;
// scalar occurrences in arrays count independently, not as distinct parents.
// Coverage describes values within profiled records. Summary.Complete and source
// readiness must ALSO hold before applying it to a complete current collection.
type Cardinality struct {
	Algorithm            string `json:"algorithm"`
	Normalization        string `json:"normalization"`
	Population           string `json:"population"`
	HashBits             int    `json:"hash_bits"`
	Capacity             int    `json:"capacity"`
	Retained             int    `json:"retained"`
	Sampled              bool   `json:"sampled"`
	EligibleOccurrences  int64  `json:"eligible_occurrences"`
	InspectedOccurrences int64  `json:"inspected_occurrences"`
	Coverage             string `json:"coverage"`
	ErrorModel           string `json:"error_model"`
}

func cardinalityEvidence(state *fieldState) Cardinality {
	f := state.field
	eligible := f.Types["string"] + f.Types["number"] + f.Types["boolean"]
	inspected := f.Cardinality.InspectedOccurrences
	coverage := "complete"
	switch {
	case eligible == 0:
		coverage = "not_applicable"
	case inspected == 0:
		coverage = "uninspected"
	case inspected < eligible:
		coverage = "partial"
	}
	errorModel := "hash_collision_only"
	if state.sketch.sampled {
		errorModel = "sampling_and_hash_collision"
	}
	return Cardinality{
		Algorithm: "kmv-sha256-64-v1", Normalization: "typed-json-scalar-v1",
		Population: "inspected_non_null_scalar_values", HashBits: 64,
		Capacity: state.sketch.k, Retained: len(state.sketch.values), Sampled: state.sketch.sampled,
		EligibleOccurrences: eligible, InspectedOccurrences: inspected, Coverage: coverage,
		ErrorModel: errorModel,
	}
}
