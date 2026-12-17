package records

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

var ErrExactNumericRange = errors.New("exact comparison requires DECIMAL(38,18) coverage")
var ErrExactProjectionLimit = errors.New("exact numeric projection exceeds work budget")

// ExactCell describes one selected occurrence, not every leaf in a document.
// Ordinals contains the complete array ancestry, including null/empty slots.
// Only state=number has Decimal; unsupported numbers retain their exact token.
// Missing, null, non-number, empty-array and wrong-container are not numeric zero.
type ExactCell struct {
	Ordinals []int  `json:"ordinals"`
	State    string `json:"state"`
	Token    string `json:"token,omitempty"`
	Decimal  string `json:"decimal,omitempty"`
}

// ExactDecimal produces fixed-point text without passing through float64 or a
// database JSON cast. Values outside the existing exact comparison domain fail;
// notably a cast that would round fractional digits is NOT permitted.
func ExactDecimal(raw string) (string, error) {
	if len(raw) == 0 || strings.TrimSpace(raw) != raw || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) || !json.Valid([]byte(raw)) {
		return "", ErrExactNumericRange
	}
	c, err := normalizeNumber(raw)
	if err != nil || !safeDecimal(raw) {
		return "", ErrExactNumericRange
	}
	sign := ""
	if strings.HasPrefix(c, "-") {
		sign, c = "-", c[1:]
	}
	parts := strings.Split(c, "e")
	exp := 0
	if len(parts) == 2 {
		exp, _ = strconv.Atoi(parts[1]) // validated by safeDecimal
	}
	digits := parts[0]
	if exp >= 0 {
		return sign + digits + strings.Repeat("0", exp), nil
	}
	point := len(digits) + exp
	if point <= 0 {
		return sign + "0." + strings.Repeat("0", -point) + digits, nil
	}
	return sign + digits[:point] + "." + digits[point:], nil
}

// ProjectExactNumbers is a bounded, lossless fallback for ONE selected path.
// It validates JSON with the ingestion rules, uses json.Number, and never walks
// unrelated branches for projection. Parsing still costs the complete payload.
// No partial result is returned when any budget is exceeded. maxBytes limits
// both input bytes and serialized output bytes (separately), not heap usage.
func ProjectExactNumbers(raw []byte, path []Segment, maxCells, maxBytes int) ([]ExactCell, error) {
	if maxCells <= 0 || maxBytes <= 0 || len(raw) > maxBytes || len(path) > MaxDepth {
		return nil, ErrExactProjectionLimit
	}
	for _, s := range path {
		if s.Array && s.Key != "" {
			return nil, errors.New("array segment cannot also specify a key")
		}
	}
	canonical, err := CanonicalJSON(raw)
	if err != nil {
		return nil, err
	}
	if len(canonical) > maxBytes {
		return nil, ErrExactProjectionLimit
	}
	d := json.NewDecoder(bytes.NewReader(canonical))
	d.UseNumber()
	var root any
	if err := d.Decode(&root); err != nil {
		return nil, err
	}
	cells := []ExactCell{}
	outputBytes := 2 // JSON array brackets
	emit := func(v any, ordinals []int, state string) error {
		c := ExactCell{Ordinals: append([]int{}, ordinals...), State: state}
		if state == "" {
			c.State = "non-number"
			if v == nil {
				c.State = "null"
			}
			if n, ok := v.(json.Number); ok {
				c.Token = string(n)
				var decimalErr error
				c.Decimal, decimalErr = ExactDecimal(c.Token)
				c.State = "number"
				if decimalErr != nil {
					c.State = "unsupported"
				}
			}
		}
		encoded, _ := json.Marshal(c)
		if len(cells) > 0 {
			outputBytes++
		}
		outputBytes += len(encoded)
		if len(cells) >= maxCells || outputBytes > maxBytes {
			return ErrExactProjectionLimit
		}
		cells = append(cells, c)
		return nil
	}
	var walk func(any, int, []int) error
	walk = func(v any, pos int, ordinals []int) error {
		if pos == len(path) {
			return emit(v, ordinals, "")
		}
		if path[pos].Array {
			a, ok := v.([]any)
			if !ok {
				return emit(nil, ordinals, "wrong-container")
			}
			if len(a) == 0 {
				return emit(nil, ordinals, "empty-array")
			}
			for i, child := range a {
				if err := walk(child, pos+1, append(ordinals, i)); err != nil {
					return err
				}
			}
			return nil
		}
		obj, ok := v.(map[string]any)
		if !ok {
			return emit(nil, ordinals, "wrong-container")
		}
		child, exists := obj[path[pos].Key]
		if !exists {
			return emit(nil, ordinals, "missing")
		}
		return walk(child, pos+1, ordinals)
	}
	if err := walk(root, 0, nil); err != nil {
		return nil, err
	}
	return cells, nil
}
