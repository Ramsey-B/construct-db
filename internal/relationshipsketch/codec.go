package relationshipsketch

import (
	"bytes"
	"container/heap"
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
)

type savedEntry struct {
	Hash  string
	Count uint64
}
type savedSketch struct {
	Version  int
	Field    Field
	Capacity int
	Observed uint64
	Cutoff   string
	Entries  []savedEntry
}

// RoutingHashes returns a sorted copy of retained coordinated hashes for a
// bounded inverted candidate index. No shared hash is NOT proof of no semantic
// relationship: skew can remove all comparable source values at this capacity.
// Hashes remain private evidence, not anonymized data or executable join keys.
func (s *Sketch) RoutingHashes() []string {
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.counts))
	for h := range s.counts {
		out = append(out, hex.EncodeToString(h[:]))
	}
	sort.Strings(out)
	return out
}

// MarshalBinary is a versioned canonical JSON encoding, not a public API or an
// anonymized export. Persist it only in the trusted metadata plane.
func (s *Sketch) MarshalBinary() ([]byte, error) {
	if s == nil || s.counts == nil {
		return nil, ErrConfig
	}
	w := savedSketch{Version: 1, Field: s.field, Capacity: s.capacity, Observed: s.observed, Entries: []savedEntry{}}
	if s.cutoff != nil {
		w.Cutoff = hex.EncodeToString(s.cutoff[:])
	}
	for h, count := range s.counts {
		w.Entries = append(w.Entries, savedEntry{hex.EncodeToString(h[:]), count})
	}
	sort.Slice(w.Entries, func(i, j int) bool { return w.Entries[i].Hash < w.Entries[j].Hash })
	return json.Marshal(w)
}

// Restore rejects unknown versions, noncanonical/duplicate/unknown JSON keys,
// invalid cutoffs/counts, oversized payloads and changed field/capacity bindings.
func Restore(data []byte, field Field, capacity int) (*Sketch, error) {
	if len(data) > 2<<20 {
		return nil, ErrConfig
	}
	var w savedSketch
	if json.Unmarshal(data, &w) != nil || w.Version != 1 || w.Field != field || w.Capacity != capacity {
		return nil, ErrDomain
	}
	s, err := New(field, capacity)
	if err != nil {
		return nil, err
	}
	if len(w.Entries) > capacity || w.Entries == nil {
		return nil, ErrConfig
	}
	decode := func(text string) (valueHash, error) {
		var h valueHash
		b, err := hex.DecodeString(text)
		if err != nil || len(b) != len(h) {
			return h, ErrConfig
		}
		copy(h[:], b)
		return h, nil
	}
	if w.Cutoff != "" {
		h, err := decode(w.Cutoff)
		if err != nil {
			return nil, err
		}
		s.cutoff = &h
		if len(w.Entries) != capacity {
			return nil, ErrConfig
		}
	}
	var total uint64
	for _, entry := range w.Entries {
		h, err := decode(entry.Hash)
		if err != nil || entry.Count == 0 || s.counts[h] != 0 || !below(h, s.cutoff) || math.MaxUint64-total < entry.Count {
			return nil, ErrConfig
		}
		total += entry.Count
		s.counts[h] = entry.Count
		s.values = append(s.values, h)
	}
	if total > w.Observed || s.cutoff == nil && total != w.Observed || s.cutoff != nil && total == w.Observed {
		return nil, ErrConfig
	}
	s.observed = w.Observed
	heap.Init(&s.values)
	canonical, _ := s.MarshalBinary()
	if !bytes.Equal(canonical, data) {
		return nil, ErrConfig
	}
	return s, nil
}
