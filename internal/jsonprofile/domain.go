package jsonprofile

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
)

const DomainCapacity = 32
const DomainAlgorithm = "exact-json-domain-v1"

// ValueDomain is private, exact scalar evidence. It is populated only when the
// entire eligible population was inspected, has one queryable scalar kind, and
// contains at most DomainCapacity distinct values.
type ValueDomain struct {
	Algorithm string   `json:"algorithm"`
	Kind      string   `json:"kind"`
	Coverage  string   `json:"coverage"`
	JSON      []string `json:"json_values"`
}

type domainState struct {
	kind     string
	values   map[string]bool
	overflow bool
	unknown  bool
}

func domainValue(token any) (string, string, bool) {
	switch value := token.(type) {
	case string:
		raw, _ := json.Marshal(value)
		if len(raw) > ExampleBytes {
			return "", "", false
		}
		return "string", string(raw), true
	case bool:
		return "boolean", strconv.FormatBool(value), true
	case json.Number:
		number, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return "", "", false
		}
		return "integer", strconv.FormatInt(number, 10), true
	default:
		return "", "", false
	}
}

func (d *domainState) add(token any) {
	kind, value, ok := domainValue(token)
	if !ok {
		// An unretained scalar makes the set incomplete. Null/containers do not
		// belong to the scalar domain, but long strings and unsupported numbers
		// cannot silently disappear while shorter values remain "complete".
		switch token.(type) {
		case string, json.Number:
			d.unknown, d.values = true, nil
		}
		return
	}
	if d.unknown || d.overflow {
		return
	}
	if d.kind != "" && d.kind != kind {
		d.unknown = true
		d.values = nil
		return
	}
	d.kind = kind
	if d.values == nil {
		d.values = map[string]bool{}
	}
	d.values[value] = true
	if len(d.values) > DomainCapacity {
		d.values = nil
		d.overflow = true
	}
}

func (d *domainState) merge(in domainState) {
	if d.unknown || in.unknown || d.overflow || in.overflow ||
		(d.kind != "" && in.kind != "" && d.kind != in.kind) {
		d.kind, d.values, d.unknown = "", nil, true
		d.overflow = d.overflow || in.overflow
		return
	}
	if d.kind == "" {
		d.kind = in.kind
	}
	if d.values == nil {
		d.values = map[string]bool{}
	}
	for value := range in.values {
		d.values[value] = true
		if len(d.values) > DomainCapacity {
			d.values = nil
			d.overflow = true
			return
		}
	}
}

func (d domainState) summary(field Field) *ValueDomain {
	if d.unknown || d.overflow || d.kind == "" || len(d.values) == 0 ||
		!field.ValueCoverageComplete || field.Cardinality.Coverage != "complete" {
		return nil
	}
	if d.kind == "integer" && !field.ExactInt64() {
		return nil
	}
	eligible := field.Types["string"] + field.Types["number"] + field.Types["boolean"]
	switch d.kind {
	case "string":
		if field.Types["string"] != eligible {
			return nil
		}
	case "boolean":
		if field.Types["boolean"] != eligible {
			return nil
		}
	case "integer":
		if field.Types["number"] != eligible {
			return nil
		}
	default:
		return nil
	}
	values := make([]string, 0, len(d.values))
	for value := range d.values {
		values = append(values, value)
	}
	sort.Strings(values)
	return &ValueDomain{Algorithm: DomainAlgorithm, Kind: d.kind, Coverage: "complete", JSON: values}
}

func decodeDomain(in *ValueDomain, field Field) (domainState, error) {
	var state domainState
	if in == nil {
		if field.Types["string"]+field.Types["number"]+field.Types["boolean"] > 0 {
			state.unknown = true
		}
		return state, nil
	}
	if in.Algorithm != DomainAlgorithm || in.Coverage != "complete" || len(in.JSON) == 0 || len(in.JSON) > DomainCapacity {
		return state, ErrEvidence
	}
	for i, value := range in.JSON {
		if len(value) > ExampleBytes || !json.Valid([]byte(value)) || (i > 0 && in.JSON[i-1] >= value) {
			return domainState{}, ErrEvidence
		}
		decoder := json.NewDecoder(bytes.NewBufferString(value))
		decoder.UseNumber()
		var token any
		if decoder.Decode(&token) != nil {
			return domainState{}, ErrEvidence
		}
		kind, canonical, ok := domainValue(token)
		if !ok || kind != in.Kind || canonical != value {
			return domainState{}, ErrEvidence
		}
		state.add(token)
	}
	if !reflect.DeepEqual(in, state.summary(field)) {
		return domainState{}, ErrEvidence
	}
	return state, nil
}

func (f Field) ValidateDomain() error {
	_, err := decodeDomain(f.Domain, f)
	return err
}
