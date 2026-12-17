package trino

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

type cutPageFake struct {
	rows      [][]json.RawMessage
	calls     int
	statement string
}

func (f *cutPageFake) QueryObserved(_ context.Context, q string, _ func(string) error) (Result, error) {
	f.calls++
	f.statement = q
	return Result{Rows: f.rows}, nil
}

func TestSummaryPhysicalCutPage(t *testing.T) {
	row := func(v ...any) []json.RawMessage {
		r := make([]json.RawMessage, len(v))
		for i, x := range v {
			r[i], _ = json.Marshal(x)
		}
		return r
	}
	table := TableName{"lake", "fixture", "cuts"}
	good := row(129, "lake", "fixture", "arbitrary", int64(9007199254740993), "00000000-0000-0000-0000-000000000001", 7)
	f := &cutPageFake{rows: [][]json.RawMessage{good}}
	cuts, err := ReadSummaryPhysicalCuts(context.Background(), f, table, 77, 128, 129, 128)
	if err != nil || len(cuts) != 1 || cuts[0].Source.SnapshotID != 9007199254740993 || !strings.Contains(f.statement, "WHERE ordinal>128 ORDER BY ordinal LIMIT 1") {
		t.Fatal(cuts, err, f.statement)
	}
	for _, bad := range [][][]json.RawMessage{nil, {good, good}, {row(130, "lake", "fixture", "arbitrary", 1, "00000000-0000-0000-0000-000000000001", 7)}, {row(129, "foreign", "fixture", "arbitrary", 1, "00000000-0000-0000-0000-000000000001", 7)}, {row(129, "lake", "fixture", "arbitrary", 1, "bad-uuid", 7)}, {row(129, "lake", "fixture", "arbitrary", 1, "00000000-0000-0000-0000-000000000001", 0)}, {row(129, "lake", "fixture", "arbitrary", nil, "00000000-0000-0000-0000-000000000001", 7)}} {
		f.rows = bad
		if _, e := ReadSummaryPhysicalCuts(context.Background(), f, table, 77, 128, 129, 128); e == nil {
			t.Fatal("invalid page accepted", bad)
		}
	}
	before := f.calls
	if _, err = ReadSummaryPhysicalCuts(context.Background(), f, table, 77, 0, 1000, 129); err == nil || f.calls != before {
		t.Fatal("unbounded read", err)
	}
}

func TestSummaryCutIndexPinnedAndBound(t *testing.T) {
	in := SummaryCutIndexInput{Namespace: "generic", SourceRoot: strings.Repeat("a", 64), ScopeUUID: "00000000-0000-0000-0000-000000000001", Scopes: SummaryScopeCut{Table: TableName{"lake", "fixture", "scopes"}, SnapshotID: 9007199254740993}, Count: 1000000}
	target := TableName{"lake", "fixture", "cuts"}
	statement, err := summaryCutIndexStatement(in, target)
	if err != nil || !strings.Contains(statement, "FOR VERSION AS OF 9007199254740993") || !strings.Contains(statement, "count(DISTINCT source_uuid)=1") || len(statement) > 2048 {
		t.Fatal(statement, err)
	}
	binding, _ := SummaryCutIndexBinding(in, target)
	in.Count = 1
	next, _ := summaryCutIndexStatement(in, target)
	b, _ := SummaryCutIndexBinding(in, target)
	if statement != next || b == binding {
		t.Fatal("count changes query shape or is unbound")
	}
	if _, err = SummaryCutIndexBinding(in, in.Scopes.Table); err == nil {
		t.Fatal("input/output alias accepted")
	}
}
