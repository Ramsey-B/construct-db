package trino

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/big"
	"strconv"
	"unicode/utf8"

	"jsonstorage/internal/queryspec"
)

// DecodeOutput verifies the complete bounded answer against the admitted
// summary. It never returns partial data on error. The host must execute all
// guards and result statements on the same protected cut; successful decoding
// does not establish source authority or authorize releasing remote read holds.
// Grouped answers carry their payload in summary; only records need a separate
// payload result (including empty record results).
func (p QueryProgram) DecodeOutput(summary Result, payload *Result) (queryspec.Output, error) {
	if p.page != nil {
		return queryspec.Output{}, ErrQueryOutputInvalid
	}
	return p.decodeOutput(summary, payload)
}

func (p QueryProgram) decodeOutput(summary Result, payload *Result) (queryspec.Output, error) {
	bad := func() (queryspec.Output, error) { return queryspec.Output{}, ErrQueryOutputInvalid }
	s, err := p.outputSummary(summary)
	if err != nil {
		return queryspec.Output{}, err
	}
	out := queryspec.Output{Count: s.count, Sum: s.sum}
	if p.payload == "" && !p.grouped {
		if payload != nil {
			return bad()
		}
		return out, nil
	}
	columns := []Column{{"id", "varchar"}, {"payload", "varchar"}}
	rows := s.groups
	if p.grouped {
		if payload != nil {
			return bad()
		}
		// Reuse exact key/body/count/sum validation without a second query.
		groupRows := make([][]json.RawMessage, 0, len(summary.Rows))
		if rows == 0 {
			if len(summary.Rows) != 1 || string(summary.Rows[0][5]) != "null" || string(summary.Rows[0][6]) != "null" {
				return bad()
			}
		} else {
			for _, row := range summary.Rows {
				groupRows = append(groupRows, row[5:])
			}
		}
		payload = &Result{ID: summary.ID, Stats: summary.Stats, Columns: columns, Rows: groupRows}
	} else {
		columns = append(columns, Column{"content_hash", "varchar"})
		rows = s.count
	}
	if payload == nil || !queryResultShape(*payload, columns) || !p.grouped && payload.ID == summary.ID || int64(len(payload.Rows)) != rows {
		return bad()
	}
	var received int64
	var previous string
	count, sum := new(big.Int), new(big.Int)
	seen := map[string]bool{}
	for i, row := range payload.Rows {
		if len(row) != len(columns) {
			return bad()
		}
		id, ok := queryWireString(row[0])
		if !ok || id == "" || i > 0 && p.order == nil && id <= previous {
			return bad()
		}
		previous = id
		body, ok := queryWireString(row[1])
		if !ok {
			return bad()
		}
		if p.grouped {
			received += int64(len(body))
			if received > int64(p.limits.Bytes) {
				return queryspec.Output{}, ErrQueryOutputBudget
			}
			group, key, err := p.decodeGroup(id, body)
			if err != nil || seen[key] {
				return bad()
			}
			seen[key] = true
			count.Add(count, big.NewInt(group.Count))
			if group.Sum != nil {
				n, _ := new(big.Int).SetString(*group.Sum, 10)
				sum.Add(sum, n)
			}
			out.Groups = append(out.Groups, group)
		} else {
			// Bound allocation before base64 decoding; decoded size is checked
			// again because padding affects it. Only requested result rows reach Go.
			remaining := int64(p.limits.Bytes) - received
			if int64(len(body)) > int64(base64.StdEncoding.EncodedLen(int(remaining))) {
				return queryspec.Output{}, ErrQueryOutputBudget
			}
			raw, err := base64.StdEncoding.Strict().DecodeString(body)
			if err != nil || base64.StdEncoding.EncodeToString(raw) != body || !utf8.Valid(raw) || !json.Valid(raw) {
				return bad()
			}
			received += int64(len(raw))
			if received > int64(p.limits.Bytes) {
				return queryspec.Output{}, ErrQueryOutputBudget
			}
			hash, ok := queryWireString(row[2])
			digest := sha256.Sum256(raw)
			if !ok || hash != hex.EncodeToString(digest[:]) {
				return bad()
			}
			if p.order != nil {
				record := queryspec.Record{ID: id, Raw: string(raw)}
				if id == p.page.AfterID || seen[id] {
					return bad()
				}
				seen[id] = true
				if len(out.Records) > 0 {
					cmp, err := queryspec.CompareOrderedRecords(out.Records[len(out.Records)-1], record, *p.order, p.orderField)
					if err != nil || cmp >= 0 {
						return bad()
					}
				}
			}
			out.Records = append(out.Records, queryspec.Record{ID: id, Raw: string(raw)})
		}
	}
	if received != s.bytes || p.grouped && (count.Cmp(big.NewInt(s.count)) != 0 || s.sum != nil && sum.String() != *s.sum) {
		return bad()
	}
	return out, nil
}

func queryResultShape(r Result, columns []Column) bool {
	return r.ID != "" && r.Stats.State == "FINISHED" && !r.CancelAcknowledged && !r.Reconciled && r.CatalogCommit == nil && r.UpdateCount == nil && sameColumns(r.Columns, columns)
}

// SQL emits canonical DECIMAL(38,0) text, not exponents, padded or signed zero.
func queryExactSum(s string) bool {
	if len(s) == 0 || len(s) > 39 {
		return false
	}
	n, ok := new(big.Int).SetString(s, 10)
	return ok && n.String() == s && len(new(big.Int).Abs(n).String()) <= 38
}

func queryWireString(raw []byte) (string, bool) {
	var s string
	if len(raw) < 2 || raw[0] != '"' || !utf8.Valid(raw) || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

// This small fixed-shape decoder is for engine envelopes, NOT user JSON.
// Duplicate, missing, case-folded and extra keys must not normalize silently.
func queryOutputObject(raw []byte, names ...string) (map[string]json.RawMessage, bool) {
	if !utf8.Valid(raw) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return nil, false
	}
	allowed := map[string]bool{}
	for _, name := range names {
		allowed[name] = true
	}
	out := map[string]json.RawMessage{}
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || !allowed[name] || out[name] != nil {
			return nil, false
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, false
		}
		out[name] = value
	}
	if token, err = d.Token(); err != nil || token != json.Delim('}') || len(out) != len(names) {
		return nil, false
	}
	_, err = d.Token()
	return out, err == io.EOF
}

func (p QueryProgram) decodeGroup(id, body string) (queryspec.Group, string, error) {
	bad := func() (queryspec.Group, string, error) { return queryspec.Group{}, "", ErrQueryOutputInvalid }
	object, ok := queryOutputObject([]byte(body), "keys", "count", "sum")
	if !ok || string(object["keys"]) != id {
		return bad()
	}
	var g queryspec.Group
	if json.Unmarshal(object["count"], &g.Count) != nil || g.Count <= 0 || json.Unmarshal(object["sum"], &g.Sum) != nil || (g.Sum != nil) != (p.mode == "sum") || g.Sum != nil && !queryExactSum(*g.Sum) {
		return bad()
	}
	var keys []json.RawMessage
	if json.Unmarshal(object["keys"], &keys) != nil || len(keys) != len(p.groupTypes) {
		return bad()
	}
	for i, raw := range keys {
		obj, ok := queryOutputObject(raw, "type", "state", "value")
		if !ok {
			return bad()
		}
		typ, typeOK := queryWireString(obj["type"])
		state, stateOK := queryWireString(obj["state"])
		if !typeOK || !stateOK || typ != p.groupTypes[i] {
			return bad()
		}
		var value any
		if state == "null" || state == "missing" {
			if string(obj["value"]) != "null" {
				return bad()
			}
		} else if state == "value" {
			switch typ {
			case "string":
				v, ok := queryWireString(obj["value"])
				if !ok {
					return bad()
				}
				value = v
			case "integer":
				v, err := strconv.ParseInt(string(obj["value"]), 10, 64)
				if err != nil || strconv.FormatInt(v, 10) != string(obj["value"]) {
					return bad()
				}
				value = v
			case "boolean":
				if string(obj["value"]) != "true" && string(obj["value"]) != "false" {
					return bad()
				}
				value = string(obj["value"]) == "true"
			default:
				return bad()
			}
		} else {
			return bad()
		}
		canonical, _ := json.Marshal(value)
		g.Keys = append(g.Keys, queryspec.GroupKey{Type: typ, State: state, Value: canonical})
	}
	canonical, _ := json.Marshal(g.Keys)
	return g, string(canonical), nil
}
