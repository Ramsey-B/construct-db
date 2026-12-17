package trino

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func outputWire(v any) json.RawMessage { b, _ := json.Marshal(v); return b }

func outputStatus(count int64, sum *string, bytes, groups int64) Result {
	return Result{ID: "summary", Stats: Stats{State: "FINISHED"}, Columns: []Column{{"n", "bigint"}, {"total", "varchar"}, {"invalid", "bigint"}, {"bytes", "bigint"}, {"ngroups", "bigint"}}, Rows: [][]json.RawMessage{{outputWire(count), outputWire(sum), outputWire(0), outputWire(bytes), outputWire(groups)}}}
}

func outputPayload(grouped bool, rows ...[]json.RawMessage) Result {
	columns := []Column{{"id", "varchar"}, {"payload", "varchar"}}
	if !grouped {
		columns = append(columns, Column{"content_hash", "varchar"})
	}
	return Result{ID: "payload", Stats: Stats{State: "FINISHED"}, Columns: columns, Rows: rows}
}

func outputRecord(id, raw string) []json.RawMessage {
	hash := sha256.Sum256([]byte(raw))
	return []json.RawMessage{outputWire(id), outputWire(base64.StdEncoding.EncodeToString([]byte(raw))), outputWire(hex.EncodeToString(hash[:]))}
}

func cloneOutputResult(r Result) Result {
	b, _ := json.Marshal(r)
	var out Result
	_ = json.Unmarshal(b, &out)
	return out
}

func TestQueryDecodeRecords(t *testing.T) {
	p := QueryProgram{Summary: "summary", payload: "payload", mode: "records", limits: queryspec.Limits{Rows: 2, Bytes: 1000}}
	raws := []string{" {\"noise\":1,\"noise\":2,\"x\":9007199254740993,\"name\":\"é\"}\n", "null"}
	s := outputStatus(2, nil, int64(len(raws[0])+len(raws[1])), 0)
	r := outputPayload(false, outputRecord("a", raws[0]), outputRecord("b", raws[1]))
	out, err := p.DecodeOutput(s, &r)
	if err != nil || out.Count != 2 || !reflect.DeepEqual(out.Records, []queryspec.Record{{ID: "a", Raw: raws[0]}, {ID: "b", Raw: raws[1]}}) {
		t.Fatal(out, err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Result, *Result)
		want   error
	}{
		{"missing_row", func(s, r *Result) { r.Rows = r.Rows[:1] }, ErrQueryOutputInvalid},
		{"extra_row", func(s, r *Result) { r.Rows = append(r.Rows, r.Rows[0]) }, ErrQueryOutputInvalid},
		{"duplicate_id", func(s, r *Result) { r.Rows[1][0] = r.Rows[0][0] }, ErrQueryOutputInvalid},
		{"unsorted", func(s, r *Result) { r.Rows[0], r.Rows[1] = r.Rows[1], r.Rows[0] }, ErrQueryOutputInvalid},
		{"empty_id", func(s, r *Result) { r.Rows[0][0] = outputWire("") }, ErrQueryOutputInvalid},
		{"null_id", func(s, r *Result) { r.Rows[0][0] = outputWire(nil) }, ErrQueryOutputInvalid},
		{"null_payload", func(s, r *Result) { r.Rows[0][1] = outputWire(nil) }, ErrQueryOutputInvalid},
		{"bad_hash", func(s, r *Result) { r.Rows[0][2] = outputWire(strings.Repeat("0", 64)) }, ErrQueryOutputInvalid},
		{"bad_base64", func(s, r *Result) { r.Rows[0][1] = outputWire("!bad") }, ErrQueryOutputInvalid},
		{"base64_newline", func(s, r *Result) {
			r.Rows[0][1] = outputWire(base64.StdEncoding.EncodeToString([]byte(raws[0])) + "\n")
		}, ErrQueryOutputInvalid},
		{"invalid_json", func(s, r *Result) { r.Rows[0] = outputRecord("a", "{bad") }, ErrQueryOutputInvalid},
		{"invalid_utf8", func(s, r *Result) { r.Rows[0] = outputRecord("a", string([]byte{'"', 255, '"'})) }, ErrQueryOutputInvalid},
		{"wrong_bytes", func(s, r *Result) { s.Rows[0][3] = outputWire(1) }, ErrQueryOutputInvalid},
		{"byte_budget", func(s, r *Result) { r.Rows[0] = outputRecord("a", `"`+strings.Repeat("x", 1000)+`"`) }, ErrQueryOutputBudget},
		{"wrong_width", func(s, r *Result) { r.Rows[0] = r.Rows[0][:2] }, ErrQueryOutputInvalid},
		{"wrong_column", func(s, r *Result) { r.Columns[2].Name = "other" }, ErrQueryOutputInvalid},
		{"wrong_type", func(s, r *Result) { r.Columns[0].Type = "bigint" }, ErrQueryOutputInvalid},
		{"nonterminal", func(s, r *Result) { r.Stats.State = "RUNNING" }, ErrQueryOutputInvalid},
		{"failed", func(s, r *Result) { r.Stats.State = "FAILED" }, ErrQueryOutputInvalid},
		{"cancel_ack", func(s, r *Result) { r.CancelAcknowledged = true }, ErrQueryOutputInvalid},
		{"write_receipt", func(s, r *Result) { n := int64(2); r.UpdateCount = &n }, ErrQueryOutputInvalid},
		{"reconciled_write", func(s, r *Result) { r.Reconciled = true }, ErrQueryOutputInvalid},
		{"same_query", func(s, r *Result) { r.ID = s.ID }, ErrQueryOutputInvalid},
		{"no_query_id", func(s, r *Result) { r.ID = "" }, ErrQueryOutputInvalid},
		{"summary_nonterminal", func(s, r *Result) { s.Stats.State = "FINISHING" }, ErrQueryOutputInvalid},
		{"summary_missing_columns", func(s, r *Result) { s.Columns = nil }, ErrQueryOutputInvalid},
		{"summary_type", func(s, r *Result) { s.Columns[0].Type = "double" }, ErrQueryOutputInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := cloneOutputResult(s), cloneOutputResult(r)
			tc.mutate(&a, &b)
			out, err := p.DecodeOutput(a, &b)
			if !errors.Is(err, tc.want) || !reflect.DeepEqual(out, queryspec.Output{}) {
				t.Fatal(out, err)
			}
		})
	}
	if _, err := p.DecodeOutput(s, nil); err == nil {
		t.Fatal("missing payload accepted")
	}
	empty := outputPayload(false)
	if out, err := p.DecodeOutput(outputStatus(0, nil, 0, 0), &empty); err != nil || out.Count != 0 || len(out.Records) != 0 {
		t.Fatal(out, err)
	}
}

func groupOutputRow(keys, count, sum string) []json.RawMessage {
	return []json.RawMessage{outputWire(keys), outputWire(`{"keys":` + keys + `,"count":` + count + `,"sum":` + sum + `}`)}
}

// groupOutput combines the receipt and groups as the single SQL statement does.
func groupOutput(status, payload Result) Result {
	out := cloneOutputResult(status)
	out.Columns = append(out.Columns, Column{"id", "varchar"}, Column{"payload", "varchar"})
	out.Rows = nil
	for _, row := range payload.Rows {
		out.Rows = append(out.Rows, append(append([]json.RawMessage{}, status.Rows[0]...), row...))
	}
	if len(out.Rows) == 0 {
		out.Rows = [][]json.RawMessage{append(append([]json.RawMessage{}, status.Rows[0]...), outputWire(nil), outputWire(nil))}
	}
	return out
}

func TestQueryDecodeGroups(t *testing.T) {
	p := QueryProgram{Summary: "summary", mode: "sum", grouped: true, groupTypes: []string{"string", "integer", "boolean"}, limits: queryspec.Limits{Rows: 10, Bytes: 1 << 16}}
	keys := `[{"type":"string","state":"value","value":"é"},{"type":"integer","state":"value","value":9007199254740993},{"type":"boolean","state":"value","value":true}]`
	row := groupOutputRow(keys, "2", `"18446744073709551614"`)
	sum := "18446744073709551614"
	r := outputPayload(true, row)
	var body string
	_ = json.Unmarshal(row[1], &body)
	s := outputStatus(2, &sum, int64(len(body)), 1)
	if out, err := p.DecodeOutput(groupOutput(s, r), nil); err != nil || len(out.Groups) != 1 || string(out.Groups[0].Keys[1].Value) != "9007199254740993" {
		t.Fatal(out, err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"count_mismatch", `"count":2`, `"count":1`},
		{"sum_mismatch", sum, "18446744073709551613"},
		{"duplicate_count", `"count":2`, `"count":2,"count":2`},
		{"case_fold", `"count":2`, `"Count":2`},
		{"unknown_member", `"count":2`, `"other":0,"count":2`},
		{"missing_member", `,"count":2`, ""},
		{"zero_count", `"count":2`, `"count":0`},
		{"negative_count", `"count":2`, `"count":-1`},
		{"overflow_count", `"count":2`, `"count":9223372036854775808`},
		{"exponent_key", "9007199254740993", "9e15"},
		{"overflow_key", "9007199254740993", "9223372036854775808"},
		{"null_value", `"value":true`, `"value":null`},
		{"wrong_type", `"type":"integer"`, `"type":"string"`},
		{"wrong_state", `"state":"value"`, `"state":"other"`},
		{"duplicate_key_member", `"type":"boolean"`, `"type":"boolean","type":"boolean"`},
		{"sum_noncanonical", sum, "018446744073709551614"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := cloneOutputResult(r)
			changed := strings.Replace(body, tc.old, tc.new, 1)
			b.Rows[0][1] = outputWire(changed)
			// Update the byte receipt and key ID to isolate structural validation.
			a := cloneOutputResult(s)
			a.Rows[0][3] = outputWire(len(changed))
			var obj map[string]json.RawMessage
			_ = json.Unmarshal([]byte(changed), &obj)
			if obj["keys"] != nil {
				b.Rows[0][0] = outputWire(string(obj["keys"]))
			}
			out, err := p.DecodeOutput(groupOutput(a, b), nil)
			if !errors.Is(err, ErrQueryOutputInvalid) || !reflect.DeepEqual(out, queryspec.Output{}) {
				t.Fatal(out, err)
			}
		})
	}
	for _, state := range []string{"missing", "null"} {
		keys := fmt.Sprintf(`[{"type":"string","state":%q,"value":null},{"type":"integer","state":%q,"value":null},{"type":"boolean","state":%q,"value":null}]`, state, state, state)
		r := outputPayload(true, groupOutputRow(keys, "2", outputString(sum)))
		var b string
		_ = json.Unmarshal(r.Rows[0][1], &b)
		if out, err := p.DecodeOutput(groupOutput(outputStatus(2, &sum, int64(len(b)), 1), r), nil); err != nil || out.Groups[0].Keys[0].State != state {
			t.Fatal(out, err)
		}
	}
	empty := outputPayload(true)
	if _, err := p.DecodeOutput(groupOutput(outputStatus(0, nil, 0, 0), empty), nil); err != nil {
		t.Fatal(err)
	}
}

func outputString(v string) string { return string(outputWire(v)) }

func TestQueryDecodeDuplicateGroups(t *testing.T) {
	p := QueryProgram{Summary: "summary", mode: "count", grouped: true, groupTypes: []string{"string"}, limits: queryspec.Limits{Rows: 10, Bytes: 1000}}
	// Distinct ordered wire IDs must not hide the same decoded group key.
	r := outputPayload(true, groupOutputRow(`[{"type":"string","state":"value","value":"\u0041"}]`, "1", "null"), groupOutputRow(`[{"type":"string","state":"value","value":"A"}]`, "1", "null"))
	var size int64
	for _, row := range r.Rows {
		var b string
		_ = json.Unmarshal(row[1], &b)
		size += int64(len(b))
	}
	// Order the raw IDs exactly as the engine would.
	if string(r.Rows[0][0]) > string(r.Rows[1][0]) {
		r.Rows[0], r.Rows[1] = r.Rows[1], r.Rows[0]
	}
	if _, err := p.DecodeOutput(groupOutput(outputStatus(2, nil, size, 2), r), nil); !errors.Is(err, ErrQueryOutputInvalid) {
		t.Fatal(err)
	}
}

func TestQueryDecodeAggregateOnly(t *testing.T) {
	for _, mode := range []string{"count", "sum"} {
		p := QueryProgram{Summary: "summary", mode: mode, limits: queryspec.Limits{Rows: 1, Bytes: 1}}
		var total *string
		if mode == "sum" {
			v := "-18446744073709551614"
			total = &v
		}
		s := outputStatus(100, total, 0, 0)
		if out, err := p.DecodeOutput(s, nil); err != nil || out.Count != 100 || !reflect.DeepEqual(out.Sum, total) {
			t.Fatal(out, err)
		}
		r := outputPayload(false)
		if _, err := p.DecodeOutput(s, &r); err == nil {
			t.Fatal("unexpected payload")
		}
	}
}
