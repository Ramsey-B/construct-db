package trino

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestQueryProgramOutputAdmission(t *testing.T) {
	cat, _, cases := querytest.PlanFixture()
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	for name := range cat.Collections {
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, SnapshotID: 17}
	}
	program, err := CompileQuery(in, cases[2].Plan, queryspec.Limits{Rows: 3, Bytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	result := func(row string) Result {
		var values []json.RawMessage
		if err := json.Unmarshal([]byte(row), &values); err != nil {
			t.Fatal(err)
		}
		return Result{ID: "summary", Stats: Stats{State: "FINISHED"}, Columns: []Column{{"n", "bigint"}, {"total", "varchar"}, {"invalid", "bigint"}, {"bytes", "bigint"}, {"ngroups", "bigint"}}, Rows: [][]json.RawMessage{values}}
	}
	for _, tc := range []struct {
		row  string
		want error
	}{
		{"[3,null,0,1000,0]", nil},
		{"[4,null,0,1000,0]", ErrQueryOutputBudget},
		{"[3,null,0,1001,0]", ErrQueryOutputBudget},
		{"[3,null,1,1000,0]", ErrQueryOutputInvalid},
		{"[3,null,0,-1,0]", ErrQueryOutputInvalid},
		{"[3,null,0,null,0]", ErrQueryOutputInvalid},
		{"[3,null,0,1000,1]", ErrQueryOutputInvalid},
		{"[3,null,0,1000]", ErrQueryOutputInvalid},
		{"[3.0,null,0,1000,0]", ErrQueryOutputInvalid},
		{"[3,123,0,1000,0]", ErrQueryOutputInvalid},
		{"[3,\"123\",0,1000,0]", ErrQueryOutputInvalid},
	} {
		t.Run(tc.row, func(t *testing.T) {
			sql, err := program.PayloadSQL(result(tc.row))
			if !errors.Is(err, tc.want) || tc.want != nil && sql != "" || tc.want == nil && !strings.Contains(sql, "FOR VERSION AS OF 17") {
				t.Fatal(sql, err)
			}
		})
	}
	if _, err := program.PayloadSQL(Result{}); !errors.Is(err, ErrQueryOutputInvalid) {
		t.Fatal(err)
	}
	r := result("[3,null,0,1000,0]")
	r.Rows = append(r.Rows, r.Rows[0])
	if _, err := program.PayloadSQL(r); !errors.Is(err, ErrQueryOutputInvalid) {
		t.Fatal(err)
	}
	sum, err := CompileQuery(in, cases[1].Plan, queryspec.Limits{Rows: 3, Bytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []string{`[3,"18446744073709551614",0,0,0]`, `[0,null,0,0,0]`} {
		sql, err := sum.PayloadSQL(result(row))
		if err != nil || sql != "" {
			t.Fatal(sql, err)
		}
	}
	for _, row := range []string{`[3,null,0,0,0]`, `[3,"1.1",0,0,0]`, `[3,"1e4",0,0,0]`, `[3,"+12",0,0,0]`, `[0,"0",0,0,0]`, `[3,"-0",0,0,0]`, `[3,"01",0,0,0]`, `[3,"100000000000000000000000000000000000000",0,0,0]`, `[3,"1",0,1,0]`} {
		if _, err := sum.PayloadSQL(result(row)); !errors.Is(err, ErrQueryOutputInvalid) {
			t.Fatal(row, err)
		}
	}
}

func TestQueryGroupedSingleStatement(t *testing.T) {
	cat, _, cases := querytest.PlanFixture()
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	for name := range cat.Collections {
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, SnapshotID: 17}
	}
	p, err := CompileQuery(in, cases[3].Plan, queryspec.Limits{Rows: 2, Bytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if p.payload != "" || strings.Count(p.Summary, "FROM group_payloads") != 1 || strings.Count(p.Summary, "FROM group_status") != 1 || !strings.Contains(p.Summary, "reduce_agg(") || strings.Contains(p.Summary, "OVER ()") || strings.Contains(p.Summary, "array_agg(") {
		t.Fatal("grouped output must have one result execution with pre-limit totals", p.Summary, p.payload)
	}
	for _, tc := range []struct {
		name string
		s    Result
		want error
	}{
		{"empty", groupOutput(outputStatus(0, nil, 0, 0), outputPayload(true)), nil},
		{"rows", groupOutput(outputStatus(3, nil, 10, 3), outputPayload(true)), ErrQueryOutputBudget},
		{"bytes", groupOutput(outputStatus(1, nil, 1001, 1), outputPayload(true)), ErrQueryOutputBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exercise count-mode receipts independently of fixture sum mode.
			p.mode = "count"
			sql, err := p.PayloadSQL(tc.s)
			if sql != "" || !errors.Is(err, tc.want) {
				t.Fatal(sql, err)
			}
		})
	}
}

func TestQueryGroupedReceiptValidation(t *testing.T) {
	p := QueryProgram{Summary: "summary", mode: "count", grouped: true, groupTypes: []string{"string"}, limits: queryspec.Limits{Rows: 2, Bytes: 1000}}
	r := outputPayload(true,
		groupOutputRow(`[{"type":"string","state":"value","value":"a"}]`, "1", "null"),
		groupOutputRow(`[{"type":"string","state":"value","value":"b"}]`, "1", "null"))
	var size int64
	for _, row := range r.Rows {
		var body string
		_ = json.Unmarshal(row[1], &body)
		size += int64(len(body))
	}
	s := groupOutput(outputStatus(2, nil, size, 2), r)
	if out, err := p.DecodeOutput(s, nil); err != nil || len(out.Groups) != 2 || out.Count != 2 {
		t.Fatal(out, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Result)
	}{
		{"disagreeing_count", func(r *Result) { r.Rows[1][0] = outputWire(3) }},
		{"disagreeing_bytes", func(r *Result) { r.Rows[1][3] = outputWire(size + 1) }},
		{"missing_group", func(r *Result) { r.Rows = r.Rows[:1] }},
		{"extra_group", func(r *Result) { r.Rows = append(r.Rows, r.Rows[0]) }},
		{"duplicate_group", func(r *Result) { r.Rows[1] = r.Rows[0] }},
		{"null_payload", func(r *Result) { r.Rows[0][6] = outputWire(nil) }},
		{"wrong_width", func(r *Result) { r.Rows[0] = r.Rows[0][:6] }},
		{"nonterminal", func(r *Result) { r.Stats.State = "RUNNING" }},
		{"invalid_values", func(r *Result) {
			for _, row := range r.Rows {
				row[2] = outputWire(1)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := cloneOutputResult(s)
			tc.edit(&bad)
			out, err := p.DecodeOutput(bad, nil)
			if !errors.Is(err, ErrQueryOutputInvalid) || len(out.Groups) != 0 || out.Count != 0 {
				t.Fatal(out, err)
			}
		})
	}
	if _, err := p.DecodeOutput(s, &r); !errors.Is(err, ErrQueryOutputInvalid) {
		t.Fatal("second grouped result accepted", err)
	}
}
