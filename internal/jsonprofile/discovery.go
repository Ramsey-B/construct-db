package jsonprofile

import (
	"sort"
	"strings"
)

// DiscoverySignature is PRIVATE derived metadata, not anonymized data or query
// authority. Never include hashes in public schemas, examples or model context.
// It reuses the typed scalar KMV stream; no second raw scan is required.
type DiscoverySignature struct {
	FieldID string   `json:"field_id"`
	Kind    string   `json:"kind"`
	Hashes  []uint64 `json:"hashes"`
	Sampled bool     `json:"sampled"`
	// Scheduling hints only; neither establishes a relationship or authority.
	Format              string `json:"format,omitempty"`
	StandaloneExclusion string `json:"standalone_exclusion,omitempty"`
}

const DiscoveryVersion = 8
const DiscoveryCapacity = 128
const DiscoveryMinimum = 8

func (p *Profiler) DiscoverySignatures() []DiscoverySignature {
	profile := p.Summary()
	if !profile.Complete || profile.RecordsSeen != profile.RecordsProfiled {
		return nil
	}
	var out []DiscoverySignature
	for _, f := range profile.Fields {
		kind := ""
		for k, n := range f.Types {
			if n > 0 && k != "null" {
				if kind != "" {
					kind = "mixed"
					break
				}
				kind = k
			}
		}
		if kind == "number" && f.ExactInt64() {
			kind = "integer"
		}
		if (kind != "string" && kind != "integer") || f.Cardinality.Coverage != "complete" {
			continue
		}
		state := p.fields[f.Path]
		// A population can reference just one owner. Retain singleton evidence,
		// including integer domains below the global nomination floor.
		if len(state.sketch.values) == 0 {
			continue
		}
		hashes := append([]uint64(nil), state.sketch.values...)
		sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
		sampled := state.sketch.sampled || len(hashes) > DiscoveryCapacity
		if len(hashes) > DiscoveryCapacity {
			hashes = hashes[:DiscoveryCapacity]
		}
		s := DiscoverySignature{FieldID: f.ID, Kind: kind, Hashes: hashes, Sampled: sampled}
		if kind == "string" {
			if f.Formats["uuid-shaped"] == f.Types["string"] {
				s.Format = "uuid"
			}
			if f.Formats["iso-date"]+f.Formats["rfc3339-date-time"] == f.Types["string"] {
				s.StandaloneExclusion = "date_time"
			}
			// Inspect only the already-collected exact small domain. This adds
			// no record traversal, copies no values into signatures, and never
			// extrapolates a three-example sample to the whole population.
			if !state.domain.unknown && !state.domain.overflow && len(state.domain.values) > 0 {
				booleans, placeholders := true, true
				for value := range state.domain.values {
					// Classification only: do not normalize hashed equality values.
					value = strings.ToLower(value)
					booleans = booleans && (value == `"true"` || value == `"false"`)
					placeholders = placeholders && (value == `""` || value == `"00000000-0000-0000-0000-000000000000"` || value == `"ffffffff-ffff-ffff-ffff-ffffffffffff"`)
				}
				if booleans {
					s.StandaloneExclusion = "boolean_like"
				} else if placeholders {
					s.StandaloneExclusion = "placeholder"
				}
			}
		}
		out = append(out, s)
	}
	return out
}

func (e *Evidence) DiscoverySignatures() []DiscoverySignature { return e.p.DiscoverySignatures() }

func (s DiscoverySignature) Valid() bool {
	if s.FieldID == "" || (s.Kind != "string" && s.Kind != "integer") || len(s.Hashes) < 1 || len(s.Hashes) > DiscoveryCapacity {
		return false
	}
	if s.Format != "" && (s.Format != "uuid" || s.Kind != "string") {
		return false
	}
	switch s.StandaloneExclusion {
	case "":
	case "date_time", "boolean_like", "placeholder":
		if s.Kind != "string" {
			return false
		}
	default:
		return false
	}
	for i, h := range s.Hashes {
		if i > 0 && s.Hashes[i-1] >= h {
			return false
		}
	}
	return true
}

func (s DiscoverySignature) GlobalEligible() bool {
	// String reference domains can legitimately contain one opaque key. Index
	// them regardless of spelling/field name; noisy categories are candidates,
	// not automatic relationships. Integer nomination keeps its separate floor.
	return s.ProbeEligible() && (s.Kind == "string" || len(s.Hashes) >= DiscoveryMinimum)
}

// ProbeEligible marks fields suitable for equality evidence. Small integer
// domains can probe larger indexes without being global discovery targets.
func (s DiscoverySignature) ProbeEligible() bool {
	return s.Valid() && s.StandaloneExclusion == ""
}
