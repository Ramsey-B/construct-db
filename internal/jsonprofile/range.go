package jsonprofile

import (
	"errors"
	"sort"
)

// RangeVersion deliberately differs from Version. Complete in this format means
// every supplied record was inspected for THIS range, not that these fields are
// the complete schema. Existing catalog/query consumers must reject it.
const RangeVersion = "json-profile-field-range-v1"

// FieldRange partitions canonical paths by byte order: (After, Through]. Empty
// After starts the domain; empty Through ends it. Literal property names retain
// the profiler's JSON escaping; no hash collision or integration-specific routing
// affects membership. Adjacent ranges may split an array's container from its
// leaves; each leaf still carries its complete array ancestry.
type FieldRange struct {
	After   string `json:"after"`
	Through string `json:"through"`
}

func (r FieldRange) Validate() error {
	for _, path := range []string{r.After, r.Through} {
		if path != "" {
			if len(path) > 4096 {
				return ErrEvidence
			}
			if _, _, err := pathAncestors(path); err != nil {
				return ErrEvidence
			}
		}
	}
	if r.Through != "" && r.After >= r.Through {
		return ErrEvidence
	}
	return nil
}

func (r FieldRange) Contains(path string) bool {
	return path > r.After && (r.Through == "" || path <= r.Through)
}

// Split returns two disjoint children covering exactly the original range.
func (r FieldRange) Split(at string) (FieldRange, FieldRange, error) {
	a, b := FieldRange{r.After, at}, FieldRange{at, r.Through}
	if r.Validate() != nil || at == "" || !r.Contains(at) || at == r.Through || a.Validate() != nil || b.Validate() != nil {
		return FieldRange{}, FieldRange{}, ErrEvidence
	}
	return a, b, nil
}

// RangeOverflow asks the owner to split and rebuild this range from the SAME
// immutable source. Failed evidence must not be relabeled/reused as a child.
// An empty SplitAt means one field cannot fit the metadata budget: splitting
// cannot repair that case. Depth/path/token/record failures are not split hints.
type RangeOverflow struct {
	Range   FieldRange
	SplitAt string
}

func (e *RangeOverflow) Error() string { return "profile field range exceeds work budget" }
func (e *RangeOverflow) Unwrap() error { return ErrIncomplete }

func rangeOverflow(r FieldRange, pending string, sets ...map[string]*fieldState) error {
	paths := make(map[string]bool)
	if pending != "" {
		paths[pending] = true
	}
	for _, set := range sets {
		for path := range set {
			paths[path] = true
		}
	}
	ordered := make([]string, 0, len(paths))
	for path := range paths {
		ordered = append(ordered, path)
	}
	sort.Strings(ordered)
	out := &RangeOverflow{Range: r}
	if len(ordered) > 1 {
		at := ordered[(len(ordered)-1)/2]
		if _, _, err := r.Split(at); err == nil {
			out.SplitAt = at
		}
	}
	return out
}

// NewRange retains only one field partition. It still parses the entire record,
// including branches outside the range: duplicate keys, Unicode, depth and token
// failures cannot disappear merely by choosing a different field partition.
// Fields/MetadataBytes/SketchEntries bound EACH worker state, not the union of a
// collection's published partitions. Source enumeration, disjoint record pages,
// retention and atomic whole-generation publication remain the owner's duties.
func NewRange(source Source, limits Limits, r FieldRange) (*Profiler, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	p, err := New(source, limits)
	if err != nil {
		return nil, err
	}
	p.fieldRange = &r
	return p, nil
}

func newMatchingProfiler(source Source, in *Profiler) (*Profiler, error) {
	if in.fieldRange != nil {
		return NewRange(source, in.limits, *in.fieldRange)
	}
	return New(source, in.limits)
}

func sameFieldRange(a, b *FieldRange) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// RangeCoverage validates an ordered stream of completed field partitions with
// constant retained state. Record populations are compared, NOT added: every
// field partition describes the same immutable source. It is not a repository or
// a query authority. A publisher must durably stage every partition and its
// signatures, then atomically switch the catalog only after Finish succeeds.
// A zero value is ready for its first partition. Failed Add never advances it.
type RangeCoverage struct {
	header  Summary
	through string
	started bool
	done    bool
}

func (c *RangeCoverage) Add(e *Evidence) error {
	if e == nil || e.p == nil || e.p.fieldRange == nil || c.done {
		return ErrEvidence
	}
	s := e.Summary()
	if s.Version != RangeVersion || !s.Complete || len(s.Reasons) != 0 || s.RecordsSeen != s.RecordsProfiled || s.Range.Validate() != nil {
		return ErrIncomplete
	}
	if s.Range.After != c.through {
		return ErrEvidence // missing, repeated, overlapping or out-of-order partition
	}
	if c.started && (s.Source != c.header.Source || s.Limits != c.header.Limits || s.RecordsSeen != c.header.RecordsSeen || s.RecordsProfiled != c.header.RecordsProfiled) {
		return ErrEvidence
	}
	s.Fields = nil
	c.header, c.through, c.started, c.done = s, s.Range.Through, true, s.Range.Through == ""
	return nil
}

// Finish returns a fieldless whole-source header only after the field domain is
// exhausted. It does not collect fields in memory or claim repository publication.
func (c *RangeCoverage) Finish() (Summary, error) {
	if !c.started || !c.done {
		return Summary{}, errors.Join(ErrIncomplete, errors.New("field range coverage pending"))
	}
	s := c.header
	s.Version, s.Range = Version, nil
	return s, nil
}
