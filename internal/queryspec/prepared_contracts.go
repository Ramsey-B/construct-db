package queryspec

import (
	"encoding/json"
	"jsonstorage/internal/schemacatalog"
)

// FieldWitness is supplied by trusted publication admission, never a model or
// catalog annotation. Projection identity matters: an overlapping scalar and
// compact group may have different coverage of the same logical field.
type FieldWitness struct {
	Projection string
	Field      Field
	KeyInputs  *schemacatalog.KeyInputEvidence
}

// PreparedFieldContracts is immutable, bound to one exact artifact, and cannot
// be reconstructed by JSON unmarshaling. It certifies only field compatibility,
// and optional versioned key-input validity, not integrity, coverage or ownership.
type PreparedFieldContracts struct {
	artifact  ScalarArtifact
	witnesses []FieldWitness
}

func NewPreparedFieldContracts(a ScalarArtifact, layout []Projection, witnesses []FieldWitness) (*PreparedFieldContracts, error) {
	if !ValidProjectionLayout(layout) || !a.ValidFor(a.TableUUID, a.SnapshotID, layout) {
		return nil, ErrPlan
	}
	for _, w := range witnesses {
		if w.KeyInputs != nil && (!w.KeyInputs.Valid() || w.Field.Type != "string" || w.Field.Format != "" || w.Field.Array != nil || len(w.Field.Nested) != 0) {
			return nil, ErrPlan
		}
		if _, err := NewFieldContract([]Field{w.Field}); err != nil {
			return nil, err
		}
		found := false
		for _, p := range layout {
			if p.Alias != w.Projection {
				continue
			}
			if p.Matches(w.Field) {
				found = true
			}
			if p.Type == CompactSubtreeProjection {
				for _, f := range p.Fields {
					if SameProjectionField(f, w.Field) {
						found = true
					}
				}
			}
		}
		if !found {
			return nil, ErrPlan
		}
	}
	wire, err := json.Marshal(witnesses)
	if err != nil {
		return nil, err
	}
	var owned []FieldWitness
	if err = json.Unmarshal(wire, &owned); err != nil {
		return nil, err
	}
	return &PreparedFieldContracts{artifact: a, witnesses: owned}, nil
}

// Validity is separable per present input for the two registered v1 operators.
// Every input must be compatible, even when another input is missing. Literal
// prefix/suffix and field order affect the output but not input validity.
func (e *PreparedFieldContracts) CoversTransform(a ScalarArtifact, selected []Projection, t *schemacatalog.KeyTransform, fields map[string]Field) bool {
	if e == nil || e.artifact != a || t == nil || t.Validate() != nil {
		return false
	}
	for _, id := range t.Fields {
		f, ok := fields[id]
		if !ok || f.Type != "string" || f.Array != nil || len(f.Nested) != 0 {
			return false
		}
		f.Format = "" // Format validation is an independent obligation.
		found := false
		for _, w := range e.witnesses {
			if w.Field.Format != "" || !SameProjectionField(w.Field, f) || !w.KeyInputs.Allows(t.Operator, t.Separator) {
				continue
			}
			for _, p := range selected {
				if p.Alias == w.Projection {
					found = true
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (e *PreparedFieldContracts) Covers(a ScalarArtifact, selected []Projection, fields []Field) bool {
	if e == nil || e.artifact != a || len(fields) == 0 {
		return false
	}
	for _, f := range fields {
		found := false
		for _, w := range e.witnesses {
			if w.Field.Format != f.Format || !SameProjectionField(w.Field, f) {
				continue
			}
			for _, p := range selected {
				if p.Alias == w.Projection {
					found = true
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}
