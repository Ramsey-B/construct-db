package trino

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestQueryRecordPageDecode(t *testing.T) {
	w := queryspec.RecordPageRequest{AfterID: "a", Limits: queryspec.Limits{Rows: 2, Bytes: 100}}
	p := QueryProgram{Summary: "summary", payload: "payload", mode: "records", limits: w.Limits, page: &w}
	s := outputStatus(1, nil, 2, 0)
	s.Columns = append(s.Columns, Column{"candidates", "bigint"})
	s.Rows[0] = append(s.Rows[0], outputWire(2))
	r := outputPayload(false, outputRecord("b", "{}"))
	out, err := p.DecodeRecordPage(s, &r)
	if err != nil || !out.PageComplete || !out.HasMore || out.NextAfterID != "b" || out.Returned != 1 || out.Bytes != 2 {
		t.Fatal(out, err)
	}
	if _, err := p.DecodeOutput(s, &r); err == nil {
		t.Fatal("page mistaken for complete result")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Result, *Result)
		want   error
	}{
		{"repeated_boundary", func(s, r *Result) { r.Rows[0] = outputRecord("a", "{}") }, ErrQueryOutputInvalid},
		{"backwards", func(s, r *Result) { r.Rows[0] = outputRecord("0", "{}") }, ErrQueryOutputInvalid},
		{"too_many_candidates", func(s, r *Result) { s.Rows[0][5] = outputWire(4) }, ErrQueryOutputInvalid},
		{"fewer_candidates", func(s, r *Result) { s.Rows[0][5] = outputWire(0) }, ErrQueryOutputInvalid},
		{"negative_candidates", func(s, r *Result) { s.Rows[0][5] = outputWire(-1) }, ErrQueryOutputInvalid},
		{"null_candidates", func(s, r *Result) { s.Rows[0][5] = outputWire(nil) }, ErrQueryOutputInvalid},
		{"missing_payload", func(s, r *Result) { r.Rows = nil }, ErrQueryOutputInvalid},
		{"corrupt_bytes", func(s, r *Result) { r.Rows[0][2] = outputWire("bad") }, ErrQueryOutputInvalid},
		{"oversized_first", func(s, r *Result) { s.Rows[0][0] = outputWire(0); s.Rows[0][3] = outputWire(0); r.Rows = nil }, ErrQueryOutputBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := cloneOutputResult(s), cloneOutputResult(r)
			tc.mutate(&a, &b)
			out, err := p.DecodeRecordPage(a, &b)
			if !errors.Is(err, tc.want) || !reflect.DeepEqual(out, RecordPageOutput{}) {
				t.Fatal(out, err)
			}
		})
	}
	s.Rows[0][5] = outputWire(1)
	if out, err := p.DecodeRecordPage(s, &r); err != nil || out.HasMore || out.NextAfterID != "" {
		t.Fatal(out, err)
	}
	s.Rows[0][0], s.Rows[0][3], s.Rows[0][5] = outputWire(0), outputWire(0), outputWire(0)
	r.Rows = nil
	if out, err := p.DecodeRecordPage(s, &r); err != nil || !out.PageComplete || out.HasMore || out.Returned != 0 {
		t.Fatal(out, err)
	}
}

func TestQueryRecordPageCompile(t *testing.T) {
	cat, _, cases := querytest.PlanFixture()
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	for name := range cat.Collections {
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, SnapshotID: 17}
	}
	for _, tc := range cases {
		p := tc.Plan
		p.Mode, p.SumField, p.GroupBy = "records", "", nil
		w := queryspec.RecordPageRequest{AfterID: "x'; DROP TABLE z; --", Limits: queryspec.Limits{Rows: 2, Bytes: 100}}
		program, err := CompileRecordPage(in, p, w)
		if err != nil {
			t.Fatal(err)
		}
		regular, err := CompileQuery(in, p, w.Limits)
		if err != nil || !reflect.DeepEqual(program.Integrity, regular.Integrity) || !reflect.DeepEqual(program.Coverage, regular.Coverage) || !reflect.DeepEqual(program.Contracts, regular.Contracts) || !reflect.DeepEqual(program.Transforms, regular.Transforms) {
			t.Fatal("page changed whole-source guards", err)
		}
		if strings.Contains(program.Summary, "DROP TABLE") || !strings.Contains(program.Summary, "LIMIT 3") || !strings.Contains(program.Summary, "SELECT DISTINCT id FROM matching_ids") || !strings.Contains(program.Summary, "FOR VERSION AS OF 17") {
			t.Fatal("unbounded or unsafe page SQL")
		}
	}
	if _, err := CompileRecordPage(in, cases[0].Plan, queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 1}}); err == nil {
		t.Fatal("aggregate pagination accepted")
	}
}

func TestQueryRecordPageFieldOrder(t *testing.T) {
	cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"c": {Fields: map[string]queryspec.Field{"n": {Path: []string{"n"}, Type: "integer"}}}}}
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{"c": {Table: TableName{"lake", "test", "c"}, SnapshotID: 17}}}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "records", OrderBy: &queryspec.RecordOrder{Field: "n", Desc: true}}
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 2, Bytes: 4096}}
	program, err := CompileRecordPage(in, plan, w)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ordered_ids AS", "sort_key DESC NULLS LAST", "LIMIT 3", "page_ranked AS"} {
		if !strings.Contains(program.Summary, want) {
			t.Fatal("missing", want)
		}
	}
	if _, err := CompileQuery(in, plan, w.Limits); err == nil {
		t.Fatal("unpaged order accepted")
	}
	a, b := `{"n":9007199254740993}`, `{"n":2}`
	s := outputStatus(2, nil, int64(len(a)+len(b)), 0)
	s.Columns = append(s.Columns, Column{"candidates", "bigint"})
	s.Rows[0] = append(s.Rows[0], outputWire(3))
	r := outputPayload(false, outputRecord("z", a), outputRecord("a", b))
	out, err := program.DecodeRecordPage(s, &r)
	if err != nil || out.NextAfterID != "a" {
		t.Fatal(out, err)
	}
	r = outputPayload(false, outputRecord("a", b), outputRecord("z", a))
	if _, err := program.DecodeRecordPage(s, &r); err == nil {
		t.Fatal("out-of-order values accepted")
	}
	w.AfterID = "z';--"
	program, err = CompileRecordPage(in, plan, w)
	if err != nil || !strings.Contains(program.Summary, "anchor.sort_key") || strings.Contains(program.Summary, "z';--") {
		t.Fatal(err)
	}
}
