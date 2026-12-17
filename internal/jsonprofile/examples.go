package jsonprofile

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
)

const ExampleCapacity = 3
const ExampleBytes = 128
const ExampleAlgorithm = "bottom3-sha256-json-spelling-v1"

// ValueExamples are untrusted DATA, never instructions, an enum, a frequency
// estimate, a join key or query authority. JSON strings contain encoded scalar
// JSON, preserving number spelling/precision even for JavaScript consumers.
// Strings preserve their decoded value, not the original escape spelling.
// This selection is deterministic distinct-spelling diversity, not row sampling.
type ValueExamples struct {
	Algorithm            string   `json:"algorithm"`
	Capacity             int      `json:"capacity"`
	MaxValueBytes        int      `json:"max_value_bytes"`
	EligibleOccurrences  int64    `json:"eligible_occurrences"`
	InspectedOccurrences int64    `json:"inspected_occurrences"`
	Coverage             string   `json:"coverage"`
	Truncated            bool     `json:"truncated"`
	JSON                 []string `json:"json_values"`
	ExactInt64Minimum    *int64   `json:"exact_int64_minimum,omitempty"`
	ExactInt64Maximum    *int64   `json:"exact_int64_maximum,omitempty"`
}

type exampleState struct {
	inspected int64
	truncated bool
	values    []string
	int64Min  *int64
	int64Max  *int64
}

func (e *exampleState) add(token any) {
	switch v := token.(type) {
	case string:
		if len(v) > ExampleBytes {
			return
		}
	case json.Number:
		if len(v) > ExampleBytes {
			return
		}
		if n, err := strconv.ParseInt(string(v), 10, 64); err == nil {
			if e.int64Min == nil || n < *e.int64Min {
				x := n
				e.int64Min = &x
			}
			if e.int64Max == nil || n > *e.int64Max {
				x := n
				e.int64Max = &x
			}
		}
	case bool:
	default:
		return // null/containers excluded, as with cardinality
	}
	b, _ := json.Marshal(token)
	if len(b) > ExampleBytes {
		return
	}
	e.inspected++
	e.retain(string(b))
}

func exampleLess(a, b string) bool {
	ha, hb := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	if ha == hb {
		return a < b
	} // full-value equality, never hash equality
	return bytes.Compare(ha[:], hb[:]) < 0
}

func (e *exampleState) retain(v string) {
	for _, old := range e.values {
		if old == v {
			return
		}
	}
	e.values = append(e.values, v)
	sort.Slice(e.values, func(i, j int) bool { return exampleLess(e.values[i], e.values[j]) })
	if len(e.values) > ExampleCapacity {
		e.truncated = true
		e.values = e.values[:ExampleCapacity]
	}
}

func (e *exampleState) merge(in exampleState) bool {
	if !addCount(&e.inspected, in.inspected) {
		return false
	}
	e.truncated = e.truncated || in.truncated
	if in.int64Min != nil && (e.int64Min == nil || *in.int64Min < *e.int64Min) {
		x := *in.int64Min
		e.int64Min = &x
	}
	if in.int64Max != nil && (e.int64Max == nil || *in.int64Max > *e.int64Max) {
		x := *in.int64Max
		e.int64Max = &x
	}
	for _, v := range in.values {
		e.retain(v)
	}
	return true
}

func (e exampleState) summary(f Field) *ValueExamples {
	eligible := f.Types["string"] + f.Types["number"] + f.Types["boolean"]
	coverage := "complete"
	switch {
	case eligible == 0:
		coverage = "not_applicable"
	case e.inspected == 0:
		coverage = "uninspected"
	case e.inspected != eligible:
		coverage = "partial"
	}
	out := &ValueExamples{Algorithm: ExampleAlgorithm, Capacity: ExampleCapacity,
		MaxValueBytes: ExampleBytes, EligibleOccurrences: eligible,
		InspectedOccurrences: e.inspected, Coverage: coverage, Truncated: e.truncated,
		JSON: append([]string{}, e.values...)}
	if f.ExactInt64() && coverage == "complete" && e.int64Min != nil && e.int64Max != nil {
		minimum, maximum := *e.int64Min, *e.int64Max
		out.ExactInt64Minimum, out.ExactInt64Maximum = &minimum, &maximum
	}
	return out
}

func decodeExamples(in *ValueExamples, f Field) (exampleState, error) {
	var e exampleState
	if in == nil || in.InspectedOccurrences < 0 || in.InspectedOccurrences > in.EligibleOccurrences ||
		len(in.JSON) > ExampleCapacity || int64(len(in.JSON)) > in.InspectedOccurrences ||
		(in.InspectedOccurrences > 0 && len(in.JSON) == 0) ||
		(in.Truncated && (len(in.JSON) != ExampleCapacity || in.InspectedOccurrences <= ExampleCapacity)) ||
		((in.ExactInt64Minimum == nil) != (in.ExactInt64Maximum == nil)) ||
		(in.ExactInt64Minimum != nil && (!f.ExactInt64() || in.Coverage != "complete" || *in.ExactInt64Minimum > *in.ExactInt64Maximum)) {
		return e, ErrEvidence
	}
	if in.ExactInt64Minimum != nil {
		minimum, maximum := *in.ExactInt64Minimum, *in.ExactInt64Maximum
		e.int64Min, e.int64Max = &minimum, &maximum
	}
	kinds := map[string]int64{}
	for _, v := range in.JSON {
		if len(v) > ExampleBytes || !json.Valid([]byte(v)) || !validSurrogates([]byte(v)) {
			return e, ErrEvidence
		}
		d := json.NewDecoder(bytes.NewBufferString(v))
		d.UseNumber()
		var token any
		if d.Decode(&token) != nil {
			return e, ErrEvidence
		}
		kind := ""
		switch token.(type) {
		case string:
			kind = "string"
		case json.Number:
			kind = "number"
		case bool:
			kind = "boolean"
		}
		if kind == "" || f.Types[kind] == 0 {
			return e, ErrEvidence
		}
		kinds[kind]++
		if kinds[kind] > f.Types[kind] {
			return e, ErrEvidence
		}
		b, _ := json.Marshal(token)
		if string(b) != v {
			return e, ErrEvidence
		}
		e.retain(v)
	}
	e.inspected, e.truncated = in.InspectedOccurrences, in.Truncated
	if !reflect.DeepEqual(in, e.summary(f)) {
		return exampleState{}, ErrEvidence
	}
	return e, nil
}

// SummaryWithExamples is for TRUSTED catalog persistence only. Unlike Summary,
// it contains raw values, possibly secrets. Gate all outward/model exposure with
// explicit tenant/collection/field/audience policy. Never log this summary.
func (p *Profiler) SummaryWithExamples() Summary {
	out := p.Summary()
	for i := range out.Fields {
		f := &out.Fields[i]
		f.Examples = p.fields[f.Path].examples.summary(*f)
		f.Domain = p.fields[f.Path].domain.summary(*f)
	}
	return out
}

func (e *Evidence) SummaryWithExamples() Summary { return e.p.SummaryWithExamples() }

// ValidateExamples checks persisted bounds/version/populations before exposure.
// It cannot prove the truth of evidence supplied by an untrusted catalog writer.
func (f Field) ValidateExamples() error {
	_, err := decodeExamples(f.Examples, f)
	return err
}
