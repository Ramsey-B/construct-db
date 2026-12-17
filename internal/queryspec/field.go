package queryspec

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Field is trusted catalog metadata, never a model-supplied JSON path. Array
// and Nested paths are relative to the preceding element; a non-nil empty
// Array selects a root array. Both execution dialects use this contract.
type Field struct {
	Path, Array []string
	Type        string
	Format      string
	Nested      [][]string
}

// ValidatePath preserves literal object keys (including dots, slashes, numeric
// keys and brackets). It does not interpret them as JSONPath or array indexes.
func ValidatePath(path []string) error {
	if len(path) > 16 {
		return ErrPlan
	}
	for _, key := range path {
		if len(key) > 255 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
			return ErrPlan
		}
	}
	return nil
}

func (f Field) ArrayChain() ([][]string, error) {
	if len(f.Nested) > 3 || (f.Array == nil && len(f.Nested) != 0) {
		return nil, ErrPlan
	}
	if f.Array == nil {
		return nil, nil
	}
	chain := append([][]string{f.Array}, f.Nested...)
	for _, path := range chain {
		if err := ValidatePath(path); err != nil {
			return nil, err
		}
	}
	return chain, nil
}

// PredicateLiteral validates the operator/type pair before a dialect lowers it.
// Integers never pass through float64. Nullary predicates have no literal; null
// and missing are distinct presence states, not values coerced to a field type.
func PredicateLiteral(f Field, p Predicate) (any, error) {
	if f.Type != "string" && f.Type != "integer" && f.Type != "boolean" {
		return nil, ErrPlan
	}
	if NullaryPredicate(p.Op) {
		if len(p.Value) != 0 {
			return nil, ErrPlan
		}
		return nil, nil
	}
	if len(p.Value) > 4096 || !utf8.Valid(p.Value) || !json.Valid(p.Value) {
		return nil, ErrPlan
	}
	switch f.Type {
	case "string":
		comparison := p.Op == OpGreater || p.Op == OpLess
		if p.Op != OpEqual && p.Op != OpNotEqual && p.Op != OpContains && p.Op != OpPrefix && !comparison {
			return nil, ErrPlan
		}
		var v any
		if json.Unmarshal(p.Value, &v) != nil {
			return nil, ErrPlan
		}
		s, ok := v.(string)
		if !ok {
			return nil, ErrPlan
		}
		if comparison {
			layout := ""
			switch f.Format {
			case "iso-date":
				layout = "2006-01-02"
			case "rfc3339-date-time":
				layout = time.RFC3339Nano
			default:
				return nil, ErrPlan
			}
			if _, err := time.Parse(layout, s); err != nil {
				return nil, ErrPlan
			}
		}
		return s, nil
	case "integer":
		if p.Op != OpEqual && p.Op != OpNotEqual && p.Op != OpGreater && p.Op != OpLess {
			return nil, ErrPlan
		}
		n, err := strconv.ParseInt(string(p.Value), 10, 64)
		if err != nil {
			return nil, ErrPlan
		}
		return n, nil
	case "boolean":
		if (p.Op != OpEqual && p.Op != OpNotEqual) || (string(p.Value) != "true" && string(p.Value) != "false") {
			return nil, ErrPlan
		}
		return string(p.Value) == "true", nil
	}
	return nil, ErrPlan
}
