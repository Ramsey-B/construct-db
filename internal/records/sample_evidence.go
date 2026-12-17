package records

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
)

// SampleRecord belongs to a caller-bound tenant, scope and snapshot. No claim
// about the completeness of an upstream collection follows from this sample.
type SampleRecord struct {
	ID       string
	Revision int64
	Data     json.RawMessage
}

type SampleCatalog struct {
	Records  int     `json:"records"`
	Fields   []Field `json:"fields"`
	Complete bool    `json:"fields_complete_in_sample"`
}

// InferSample reuses the original engine's structural profiler, not vendor
// schemas. No raw values, example documents or guessed descriptions are emitted.
func InferSample(ctx context.Context, docs []SampleRecord) (SampleCatalog, error) {
	if err := validateSample(docs); err != nil {
		return SampleCatalog{}, err
	}
	out := SampleCatalog{Records: len(docs), Fields: []Field{}, Complete: true}
	fields := map[string]*Field{}
	for _, doc := range docs {
		if err := ctx.Err(); err != nil {
			return SampleCatalog{}, err
		}
		raw, err := CanonicalJSON(doc.Data)
		if err != nil {
			return SampleCatalog{}, err
		}
		p, _, err := profileJSONOptions(raw, false)
		if err != nil {
			return SampleCatalog{}, err
		}
		out.Complete = out.Complete && !p.Truncated
		for _, f := range p.Fields {
			old := fields[f.Path]
			if old == nil {
				if len(fields) >= maxProfileFields {
					return SampleCatalog{}, ErrExactProjectionLimit
				}
				copy := f
				fields[f.Path] = &copy
				continue
			}
			old.RecordCount += f.RecordCount
			old.Occurrences += f.Occurrences
			old.UnsafeNumbers += f.UnsafeNumbers
			old.arrayElements += f.arrayElements
			for kind, count := range f.Types {
				old.Types[kind] += count
			}
		}
	}
	for _, f := range fields {
		out.Fields = append(out.Fields, *f)
	}
	sort.Slice(out.Fields, func(i, j int) bool { return out.Fields[i].Path < out.Fields[j].Path })
	return out, nil
}

func validateSample(docs []SampleRecord) error {
	if len(docs) > 1000 {
		return ErrExactProjectionLimit
	}
	seen := map[string]bool{}
	bytes := 0
	for _, d := range docs {
		bytes += len(d.Data)
		if d.ID == "" || d.Revision <= 0 || seen[d.ID] {
			return errors.New("invalid or duplicated sample identity")
		}
		seen[d.ID] = true
	}
	if bytes > 8<<20 {
		return ErrExactProjectionLimit
	}
	return nil
}

// KeyPair is an explicitly proposed mapping. Compound tuples are supplied, not
// guessed by concatenating values. This first assessor permits scalar paths only;
// array relationships need an explicit element/ancestry contract.
type KeyPair struct {
	Left  []Segment `json:"left"`
	Right []Segment `json:"right"`
}

type RelationshipEvidence struct {
	Status          string `json:"status"`
	Reason          string `json:"reason"`
	LeftRecords     int    `json:"left_records"`
	RightRecords    int    `json:"right_records"`
	LeftKeys        int    `json:"left_records_with_keys"`
	RightKeys       int    `json:"right_records_with_keys"`
	LeftDistinct    int    `json:"left_distinct_keys"`
	RightDistinct   int    `json:"right_distinct_keys"`
	MatchedRecords  int    `json:"matched_left_records"`
	MatchedDistinct int    `json:"matched_distinct_keys"`
	MaxTargetFanout int    `json:"max_target_fanout"`
	Executable      bool   `json:"executable"` // Always false: evidence is not a join authorization.
}

// AssessRelationship reports reproducible sample evidence, never a probability
// or proof of identity. Values remain private to this bounded operation. Types
// participate in equality; there is no case folding, coercion or fuzzy matching.
func AssessRelationship(ctx context.Context, left, right []SampleRecord, pairs []KeyPair) (RelationshipEvidence, error) {
	if len(pairs) < 1 || len(pairs) > 4 {
		return RelationshipEvidence{}, errors.New("relationship requires one to four explicit key pairs")
	}
	if err := validateSample(left); err != nil {
		return RelationshipEvidence{}, err
	}
	if err := validateSample(right); err != nil {
		return RelationshipEvidence{}, err
	}
	leftPaths, rightPaths := [][]Segment{}, [][]Segment{}
	for _, pair := range pairs {
		for _, path := range [][]Segment{pair.Left, pair.Right} {
			if len(path) > MaxDepth {
				return RelationshipEvidence{}, ErrExactProjectionLimit
			}
			for _, s := range path {
				if s.Array {
					return RelationshipEvidence{}, errors.New("array relationship requires an explicit ancestry contract")
				}
			}
		}
		leftPaths = append(leftPaths, pair.Left)
		rightPaths = append(rightPaths, pair.Right)
	}
	l, ln, err := sampleKeys(ctx, left, leftPaths)
	if err != nil {
		return RelationshipEvidence{}, err
	}
	r, rn, err := sampleKeys(ctx, right, rightPaths)
	if err != nil {
		return RelationshipEvidence{}, err
	}
	out := RelationshipEvidence{Status: "insufficient_evidence", Reason: "low_diversity_or_support", LeftRecords: len(left), RightRecords: len(right), LeftKeys: ln, RightKeys: rn, LeftDistinct: len(l), RightDistinct: len(r)}
	for key, n := range l {
		if targets := r[key]; targets > 0 {
			out.MatchedDistinct++
			out.MatchedRecords += n
		}
	}
	// Duplicates anywhere in the target scope defeat a sample-wide uniqueness
	// claim, including keys not currently referenced by this source sample.
	for _, n := range r {
		if n > out.MaxTargetFanout {
			out.MaxTargetFanout = n
		}
	}
	if out.MaxTargetFanout > 1 {
		out.Status = "ambiguous"
		out.Reason = "target_not_unique"
		return out, nil
	}
	// Conservative, explicit policy, not a confidence score: four independent
	// shared keys plus 80% source support. Tiny samples remain inconclusive.
	if out.MatchedDistinct < 4 || len(r) < 4 {
		return out, nil
	}
	if rn != len(right) || ln != len(left) {
		out.Reason = "missing_or_non_key_values"
		return out, nil
	}
	if out.MatchedRecords*5 < len(left)*4 {
		out.Reason = "weak_overlap"
		return out, nil
	}
	out.Status = "candidate"
	out.Reason = "requires_scoped_semantic_validation"
	return out, nil
}

func sampleKeys(ctx context.Context, docs []SampleRecord, paths [][]Segment) (map[string]int, int, error) {
	keys := map[string]int{}
	present := 0
	for _, doc := range docs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		raw, err := CanonicalJSON(doc.Data)
		if err != nil {
			return nil, 0, err
		}
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var root any
		if err := d.Decode(&root); err != nil {
			return nil, 0, err
		}
		parts := []string{}
		valid := true
		for _, path := range paths {
			v, known := summaryValue(root, path)
			if !known {
				valid = false
				break
			}
			switch x := v.(type) {
			case string:
				if x == "" {
					valid = false
				} else {
					parts = append(parts, "string:"+x)
				}
			case json.Number:
				parts = append(parts, "number:"+string(x))
			default:
				valid = false // null, boolean, missing, objects, arrays are not keys.
			}
			if !valid {
				break
			}
		}
		if valid {
			b, _ := json.Marshal(parts)
			keys[string(b)]++
			present++
		}
	}
	return keys, present, nil
}
