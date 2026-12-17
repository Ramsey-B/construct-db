package records

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
)

// Separate descriptors/versions keep numeric bounds independent of membership
// summaries for strings/booleans at the same logical path.
type numericSummaryPath struct {
	Array  bool      `json:"array"`
	Parent []Segment `json:"parent"`
	Path   []Segment `json:"path"`
}
type numericSynopsis struct {
	HasValues bool   `json:"has_values"`
	Min       string `json:"min"`
	Max       string `json:"max"`
}
type fileSynopsis struct {
	tokens  map[string]bool
	numeric *numericSynopsis
}

func exactDecimal(raw string) (*big.Rat, bool) {
	// Validate JSON syntax before safeDecimal/SetString; stored summaries must
	// not accidentally accept fractions, hexadecimal or other non-JSON forms.
	if !json.Valid([]byte(raw)) || !safeDecimal(raw) {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(raw)
	return r, ok
}

func decodeNumericSynopsis(raw string) (*numericSynopsis, bool) {
	if len(raw) > 256 {
		return nil, false
	}
	canonical, err := CanonicalJSON([]byte(raw))
	if err != nil {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(canonical, &fields) != nil || len(fields) != 3 || fields["has_values"] == nil || fields["min"] == nil || fields["max"] == nil {
		return nil, false
	}
	if (string(fields["has_values"]) != "true" && string(fields["has_values"]) != "false") || len(fields["min"]) < 2 || fields["min"][0] != '"' || len(fields["max"]) < 2 || fields["max"][0] != '"' {
		return nil, false
	}
	var n numericSynopsis
	if json.Unmarshal(canonical, &n) != nil {
		return nil, false
	}
	if !n.HasValues {
		return &n, n.Min == "" && n.Max == "" && string(fields["has_values"]) == "false"
	}
	lo, ok := exactDecimal(n.Min)
	if !ok {
		return nil, false
	}
	hi, ok := exactDecimal(n.Max)
	return &n, ok && lo.Cmp(hi) <= 0
}

func (n *numericSynopsis) impossible(op, value string) bool {
	if !n.HasValues {
		return true
	}
	lo, ok := exactDecimal(n.Min)
	if !ok {
		return false
	}
	hi, ok := exactDecimal(n.Max)
	if !ok {
		return false
	}
	x, ok := exactDecimal(value)
	if !ok {
		return false
	}
	switch op {
	case "eq":
		return x.Cmp(lo) < 0 || x.Cmp(hi) > 0
	case "ne":
		return lo.Cmp(x) == 0 && hi.Cmp(x) == 0
	case "gt":
		return hi.Cmp(x) <= 0
	case "gte":
		return hi.Cmp(x) < 0
	case "lt":
		return lo.Cmp(x) >= 0
	case "lte":
		return lo.Cmp(x) > 0
	}
	return false
}

// Walk object keys exactly. A heterogeneous array encountered where an object
// key was expected is conservatively unknown: DuckDB JSON pointers can interpret
// numeric key strings as array indexes, so don't infer absence from a Go map miss.
func summaryValue(value any, path []Segment) (any, bool) {
	for _, segment := range path {
		if segment.Array {
			return nil, false
		}
		if _, array := value.([]any); array {
			return nil, false
		}
		object, ok := value.(map[string]any)
		if !ok {
			return nil, true
		}
		value = object[segment.Key]
	}
	return value, true
}

func (s *Store) buildNumericSummary(ctx context.Context, tenant, key, pointer, batch, dest string, expected int64) error {
	var path numericSummaryPath
	if err := json.Unmarshal([]byte(strings.TrimPrefix(pointer, "numeric:")), &path); err != nil {
		return err
	}
	version := 3
	if path.Array {
		version = 4
	}
	rows, err := s.db.QueryContext(ctx, `SELECT data FROM worker_archive_rows`)
	if err != nil {
		return err
	}
	var actual, expanded int64
	complete := true
	n := numericSynopsis{}
	var lo, hi *big.Rat
	add := func(value any) {
		if !complete {
			return
		}
		number, ok := value.(json.Number)
		if !ok {
			return
		}
		raw, err := normalizeNumber(string(number))
		if err != nil {
			complete = false
			return
		}
		x, ok := exactDecimal(raw)
		if !ok {
			complete = false
			return
		}
		if !n.HasValues || x.Cmp(lo) < 0 {
			lo = x
			n.Min = raw
		}
		if !n.HasValues || x.Cmp(hi) > 0 {
			hi = x
			n.Max = raw
		}
		n.HasValues = true
	}
	for rows.Next() {
		var raw string
		if err = rows.Scan(&raw); err != nil {
			break
		}
		actual++
		if err = ctx.Err(); err != nil {
			break
		}
		if !complete {
			continue
		}
		d := json.NewDecoder(bytes.NewBufferString(raw))
		d.UseNumber()
		var root any
		if err = d.Decode(&root); err != nil {
			break
		}
		if !path.Array {
			value, safe := summaryValue(root, path.Path)
			if !safe {
				complete = false
				continue
			}
			add(value)
		} else {
			value, safe := summaryValue(root, path.Parent)
			if !safe {
				complete = false
				continue
			}
			elements, ok := value.([]any)
			if !ok {
				continue
			}
			expanded += int64(len(elements))
			if expanded > optimizerMaxArrayElements {
				complete = false
				continue
			}
			for i, element := range elements {
				if i%256 == 0 {
					if err = ctx.Err(); err != nil {
						break
					}
				}
				value, safe := summaryValue(element, path.Path)
				if !safe {
					complete = false
					break
				}
				add(value)
			}
			if err != nil {
				break
			}
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	if actual != expected {
		return fmt.Errorf("summary source row count differs from published batch")
	}
	if !complete {
		n = numericSynopsis{}
	}
	encoded, err := json.Marshal(n)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO file_synopses VALUES(?,?,?,?,?,?,?,?)`, tenant, key, batch, dest, actual, complete, string(encoded), version)
	return err
}
