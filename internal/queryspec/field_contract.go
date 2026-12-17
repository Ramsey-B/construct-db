package queryspec

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"time"
)

// FieldContract validates referenced JSON shapes before filtering/projection.
// It is shared by preparation and query execution, with no engine dependency.
// Validate assumes syntax/duplicate-key integrity was checked separately; it is
// not an integrity certificate or proof of projection coverage. Shared paths
// are walked once per record; no full-vector JSON trees or correlated hash keys
// survive the call. Null/missing are allowed, but every non-null ancestor and
// every array member must satisfy the contract, including nonmatching members.
type FieldContract struct {
	keys    map[string]*FieldContract
	element *FieldContract
	types   map[string]bool
	formats map[string]bool
}

func (c *FieldContract) path(path []string) *FieldContract {
	for _, key := range path {
		if c.keys == nil {
			c.keys = map[string]*FieldContract{}
		}
		if c.keys[key] == nil {
			c.keys[key] = &FieldContract{}
		}
		c = c.keys[key]
	}
	return c
}

// NewFieldContract compiles caller-owned field definitions into an immutable
// shape contract. It does not retain their mutable path slices.
func NewFieldContract(fields []Field) (*FieldContract, error) {
	root := &FieldContract{}
	for _, f := range fields {
		chain, err := f.ArrayChain()
		if err != nil {
			return nil, err
		}
		if err = ValidatePath(f.Path); err != nil {
			return nil, err
		}
		if f.Type != "string" && f.Type != "boolean" && f.Type != "integer" {
			return nil, ErrPlan
		}
		if f.Format != "" && (f.Type != "string" || f.Format != "iso-date" && f.Format != "rfc3339-date-time") {
			return nil, ErrPlan
		}
		c := root
		for _, path := range chain {
			c = c.path(path)
			if c.element == nil {
				c.element = &FieldContract{}
			}
			c = c.element
		}
		c = c.path(f.Path)
		if c.types == nil {
			c.types = map[string]bool{}
		}
		c.types[f.Type] = true
		if f.Format != "" {
			if c.formats == nil {
				c.formats = map[string]bool{}
			}
			c.formats[f.Format] = true
		}
	}
	return root, nil
}

// Validate checks every referenced ancestor and member, not only rows/elements
// that would match a predicate. Missing and null are shape-compatible; callers
// still distinguish their presence states when extracting values. The input
// record and object decoding remain record-sized; only array member traversal
// is incremental. Syntax and duplicate-key coverage are separate obligations.
func (c *FieldContract) Validate(ctx context.Context, raw json.RawMessage) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return true, nil
	}
	for typ := range c.types {
		switch typ {
		case "string":
			if raw[0] != '"' {
				return false, nil
			}
		case "boolean":
			if !bytes.Equal(raw, []byte("true")) && !bytes.Equal(raw, []byte("false")) {
				return false, nil
			}
		case "integer":
			// Keep exact JSON integer spelling even on projected fallback paths,
			// whose native JSON cast can be more permissive than public ingestion.
			digits := raw
			if digits[0] == '-' {
				digits = digits[1:]
			}
			if len(digits) == 0 || len(digits) > 1 && digits[0] == '0' {
				return false, nil
			}
			for _, b := range digits {
				if b < '0' || b > '9' {
					return false, nil
				}
			}
			if _, err := strconv.ParseInt(string(raw), 10, 64); err != nil {
				return false, nil
			}
		}
	}
	if len(c.keys) > 0 {
		if raw[0] != '{' {
			return false, nil
		}
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw, &object); err != nil {
			return false, err
		}
		for key, child := range c.keys {
			if ok, err := child.Validate(ctx, object[key]); !ok || err != nil {
				return ok, err
			}
		}
	}
	if c.element != nil {
		if raw[0] != '[' {
			return false, nil
		}
		// Retain one member at a time, not a slice plus a copy of every
		// member. The caller still owns the input record; this bounds the
		// additional array working set by the largest member, not its count.
		d := json.NewDecoder(bytes.NewReader(raw))
		if _, err := d.Token(); err != nil {
			return false, err
		}
		var value json.RawMessage
		for d.More() {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if err := d.Decode(&value); err != nil {
				return false, err
			}
			if ok, err := c.element.Validate(ctx, value); !ok || err != nil {
				return ok, err
			}
		}
		if _, err := d.Token(); err != nil {
			return false, err
		}
		if err := d.Decode(&value); err != io.EOF {
			if err == nil {
				err = ErrPlan
			}
			return false, err
		}
	}
	if len(c.formats) > 0 {
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return false, nil
		}
		for format := range c.formats {
			if !MatchesCalendarFormat(value, format) {
				return false, nil
			}
		}
	}
	return true, nil
}

// MatchesCalendarFormat uses the same exact Go calendar parser for raw and
// prepared values.
func MatchesCalendarFormat(value, format string) bool {
	switch format {
	case "iso-date":
		_, err := time.Parse("2006-01-02", value)
		return err == nil
	case "rfc3339-date-time":
		_, err := time.Parse(time.RFC3339Nano, value)
		return err == nil
	default:
		return false
	}
}
