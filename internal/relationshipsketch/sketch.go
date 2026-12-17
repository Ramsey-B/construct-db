// Package relationshipsketch builds bounded, coordinated value evidence for
// relationship discovery. It is not a query engine or semantic join authority.
//
// Hash cutoffs follow the theta rule: compare/merge only hashes strictly below
// the minimum input cutoff. This is not an Apache DataSketches wire format.
// https://datasketches.apache.org/docs/Theta/ThetaSketchSetOpsAccuracy.html
package relationshipsketch

import (
	"bytes"
	"container/heap"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	ErrConfig   = errors.New("invalid relationship sketch configuration")
	ErrDomain   = errors.New("incompatible relationship sketch domains")
	ErrValue    = errors.New("unsupported relationship scalar")
	ErrOverflow = errors.New("relationship observation counter overflow")
)

// Field identifies the population summarized. Hashes omit collection/path so
// equal typed values in different fields coordinate within the same tenant.
// Hashes are internal evidence, not anonymization of low-entropy identifiers.
type Field struct{ Tenant, Collection, Path, Kind string }

func (f Field) valid() bool {
	for _, s := range []string{f.Tenant, f.Collection, f.Path} {
		if s == "" || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			return false
		}
	}
	return len(f.Tenant) <= 128 && len(f.Collection) <= 128 && len(f.Path) <= 2048 && (f.Kind == "string" || f.Kind == "integer")
}

type valueHash [32]byte
type maxHeap []valueHash

func (h maxHeap) Len() int           { return len(h) }
func (h maxHeap) Less(i, j int) bool { return bytes.Compare(h[i][:], h[j][:]) > 0 }
func (h maxHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxHeap) Push(x any)        { *h = append(*h, x.(valueHash)) }
func (h *maxHeap) Pop() any          { old := *h; x := old[len(old)-1]; *h = old[:len(old)-1]; return x }

// Sketch consumes a complete stream of current scalar occurrences for ONE
// field/partition generation. It retains at most capacity hashes and their
// multiplicities. Builders are not safe for concurrent mutation. Replacements
// rebuild the changed partition; subtracting from a truncated sketch is unsafe.
type Sketch struct {
	field    Field
	capacity int
	observed uint64
	cutoff   *valueHash // nil means full coverage of the hash range
	values   maxHeap
	counts   map[valueHash]uint64
}

func New(field Field, capacity int) (*Sketch, error) {
	if !field.valid() || capacity < 16 || capacity > 8192 {
		return nil, ErrConfig
	}
	return &Sketch{field: field, capacity: capacity, counts: map[valueHash]uint64{}}, nil
}

// Observe accepts UTF-8 strings or canonical base-ten int64 text, according to
// field.Kind. Missing/null/boolean/container/decimal values must not be fed as
// string substitutes. Coverage/type conflicts are the caller's responsibility.
func (s *Sketch) Observe(value string) error {
	if s == nil || s.counts == nil {
		return ErrConfig
	}
	if value == "" || len(value) > 1024 || !utf8.ValidString(value) {
		return ErrValue
	}
	if s.field.Kind == "integer" {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != value {
			return ErrValue
		}
	}
	if s.observed == math.MaxUint64 {
		return ErrOverflow
	}
	b, _ := json.Marshal([]string{"relationship-values-v1", s.field.Tenant, s.field.Kind, value})
	s.observed++
	s.add(sha256.Sum256(b), 1)
	return nil
}

func below(h valueHash, cutoff *valueHash) bool {
	return cutoff == nil || bytes.Compare(h[:], cutoff[:]) < 0
}
func minCutoff(a, b *valueHash) *valueHash {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if bytes.Compare(a[:], b[:]) < 0 {
		return a
	}
	return b
}

func (s *Sketch) add(h valueHash, count uint64) {
	if !below(h, s.cutoff) {
		return
	}
	if old, ok := s.counts[h]; ok {
		s.counts[h] = old + count
		return
	}
	s.counts[h] = count
	heap.Push(&s.values, h)
	if len(s.values) > s.capacity {
		removed := heap.Pop(&s.values).(valueHash)
		delete(s.counts, removed)
		s.cutoff = &removed
	}
}

func (s *Sketch) clone() *Sketch {
	out := &Sketch{field: s.field, capacity: s.capacity, observed: s.observed, values: append(maxHeap(nil), s.values...), counts: make(map[valueHash]uint64, len(s.counts))}
	if s.cutoff != nil {
		h := *s.cutoff
		out.cutoff = &h
	}
	for h, n := range s.counts {
		out.counts[h] = n
	}
	return out
}

// MergeDisjoint merges summaries of disjoint record populations, returning an
// independent summary. The storage adapter MUST fence and validate the complete
// child manifest: adding a child twice doubles its occurrence counts. Sharing
// values between children is expected; sharing record identities is not.
func MergeDisjoint(a, b *Sketch) (*Sketch, error) { return merge(a, b) }

// Tree and durable storage adapters enforce partition identity and generations.
func merge(a, b *Sketch) (*Sketch, error) {
	if a == nil || b == nil || a.field != b.field || a.capacity != b.capacity {
		return nil, ErrDomain
	}
	if math.MaxUint64-a.observed < b.observed {
		return nil, ErrOverflow
	}
	out, _ := New(a.field, a.capacity)
	out.observed = a.observed + b.observed
	if cutoff := minCutoff(a.cutoff, b.cutoff); cutoff != nil {
		h := *cutoff
		out.cutoff = &h
	}
	for _, source := range []*Sketch{a, b} {
		for h, count := range source.counts {
			out.add(h, count)
		}
	}
	return out, nil
}

type Stats struct {
	Capacity, Retained int
	Observed           uint64
	Sampled            bool
}

func (s *Sketch) Stats() Stats { return Stats{s.capacity, len(s.counts), s.observed, s.cutoff != nil} }

// Overlap reports ONLY evidence below a common cutoff. Ratios on sampled data
// are estimates without calibrated confidence bounds, never population proofs.
// In particular, no sampled match is not evidence that no relationship exists.
// Exact means neither hash summary was truncated; it does not certify input
// coverage or exclude hash collisions. EnoughSamples is a support floor, not
// a calibrated confidence level or permission to execute a join.
type Overlap struct {
	Exact                                              bool
	EnoughSamples                                      bool
	LeftDistinct, RightDistinct, MatchedDistinct       int
	LeftOccurrences, RightOccurrences                  uint64
	LeftContainment, RightContainment, RightUniqueness *float64
}

func Compare(left, right *Sketch, minSamples int) (Overlap, error) {
	var out Overlap
	if left == nil || right == nil || left.counts == nil || right.counts == nil || left.field.Tenant != right.field.Tenant || left.field.Kind != right.field.Kind {
		return out, ErrDomain
	}
	if minSamples < 8 || minSamples > 8192 {
		return out, ErrConfig
	}
	cutoff := minCutoff(left.cutoff, right.cutoff)
	out.Exact = cutoff == nil
	for h, n := range left.counts {
		if !below(h, cutoff) {
			continue
		}
		out.LeftDistinct++
		out.LeftOccurrences += n
		if right.counts[h] > 0 {
			out.MatchedDistinct++
		}
	}
	for h, n := range right.counts {
		if !below(h, cutoff) {
			continue
		}
		out.RightDistinct++
		out.RightOccurrences += n
	}
	ratio := func(n, d float64) *float64 {
		if d == 0 {
			return nil
		}
		v := n / d
		return &v
	}
	out.LeftContainment = ratio(float64(out.MatchedDistinct), float64(out.LeftDistinct))
	out.RightContainment = ratio(float64(out.MatchedDistinct), float64(out.RightDistinct))
	out.RightUniqueness = ratio(float64(out.RightDistinct), float64(out.RightOccurrences))
	out.EnoughSamples = out.LeftDistinct >= minSamples && out.RightDistinct >= minSamples
	return out, nil
}
