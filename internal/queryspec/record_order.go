package queryspec

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

func OrderableField(f Field) bool {
	return f.Array == nil && len(f.Nested) == 0 && ValidatePath(f.Path) == nil && (f.Type == "string" || f.Type == "integer" || f.Type == "boolean")
}

// CompareOrderedRecords independently verifies the typed order of hydrated rows.
// JSON integers never pass through float64. Null/missing sort last in either
// direction. The immutable storage identity always breaks equal-value ties.
func CompareOrderedRecords(a, b Record, order RecordOrder, field Field) (int, error) {
	if order.Field == "" {
		c := strings.Compare(a.ID, b.ID)
		if order.Desc {
			c = -c
		}
		return c, nil
	}
	get := func(raw string) (any, error) {
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.UseNumber()
		var value any
		if err := dec.Decode(&value); err != nil {
			return nil, ErrPlan
		}
		for _, key := range field.Path {
			obj, ok := value.(map[string]any)
			if !ok {
				return nil, nil
			}
			value = obj[key]
		}
		if value == nil {
			return nil, nil
		}
		switch field.Type {
		case "string":
			if v, ok := value.(string); ok {
				return v, nil
			}
		case "boolean":
			if v, ok := value.(bool); ok {
				return v, nil
			}
		case "integer":
			if v, ok := value.(json.Number); ok {
				n, err := strconv.ParseInt(string(v), 10, 64)
				if err == nil {
					return n, nil
				}
			}
		}
		return nil, ErrPlan
	}
	x, err := get(a.Raw)
	if err != nil {
		return 0, err
	}
	y, err := get(b.Raw)
	if err != nil {
		return 0, err
	}
	if x == nil && y != nil {
		return 1, nil
	}
	if x != nil && y == nil {
		return -1, nil
	}
	c := 0
	if x != nil {
		switch v := x.(type) {
		case string:
			c = bytes.Compare([]byte(v), []byte(y.(string)))
		case int64:
			if v < y.(int64) {
				c = -1
			}
			if v > y.(int64) {
				c = 1
			}
		case bool:
			if v != y.(bool) {
				c = -1
				if v {
					c = 1
				}
			}
		}
	}
	if c != 0 {
		if order.Desc {
			c = -c
		}
		return c, nil
	}
	return strings.Compare(a.ID, b.ID), nil
}
