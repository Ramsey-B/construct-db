package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func summaryFixture() (SummaryInput, SummaryStage) {
	table := func(name string) TableName { return TableName{"lake", "fixture", name} }
	return SummaryInput{Tenant: "tenant'one", Namespace: "ns", Sources: []SummarySource{{table("occurrences"), 9007199254740993, ""}}},
		SummaryStage{table("members"), table("vals"), table("fields")}
}

type summaryFake struct {
	sql     []string
	fail    int
	invalid string
}

func (f *summaryFake) QueryObserved(_ context.Context, sql string, observe func(string) error) (Result, error) {
	f.sql = append(f.sql, sql)
	r := Result{ID: fmt.Sprint(len(f.sql))}
	if err := observe(r.ID); err != nil {
		return r, err
	}
	if len(f.sql) == f.fail {
		return r, errors.New("lost response")
	}
	n := "9007199254740993"
	if len(f.sql) == 2 {
		n = f.invalid
		if n == "" {
			n = "0"
		}
	}
	r.Rows = [][]json.RawMessage{{json.RawMessage(n)}}
	return r, nil
}

func TestSummaryStagingPinsAndScopes(t *testing.T) {
	in, stage := summaryFixture()
	f := &summaryFake{}
	var ids []string
	out, err := StageCountSummary(context.Background(), f, in, stage, func(id string) error { ids = append(ids, id); return nil })
	if err != nil || len(ids) != 6 || out.ValuesSnapshot != 9007199254740993 || out.FieldsSnapshot != 9007199254740993 {
		t.Fatal(out, err)
	}
	for _, want := range []string{"FOR VERSION AS OF 9007199254740993", "tenant='tenant''one'", "namespace='ns'", "record_id", "integer_wide", "decimal", "'null'"} {
		if !strings.Contains(f.sql[0], want) {
			t.Fatal("missing source contract", want)
		}
	}
	for _, sql := range f.sql {
		if strings.Contains(sql, "REPLACE") || strings.Contains(sql, "DROP ") {
			t.Fatal(sql)
		}
	}
	if !strings.Contains(f.sql[4], `"vals$snapshots"`) {
		t.Fatal(f.sql[4])
	}
}

func TestSummaryStagingRejectsInvalidNamesBeforeIO(t *testing.T) {
	for _, mutate := range []func(*SummaryInput, *SummaryStage){
		func(i *SummaryInput, s *SummaryStage) { i.Sources[0].SnapshotID = 0 },
		func(i *SummaryInput, s *SummaryStage) { s.Members = i.Sources[0].Table },
		func(i *SummaryInput, s *SummaryStage) { s.Fields = s.Values },
		func(i *SummaryInput, s *SummaryStage) { s.Fields.Table = `evil";DROP TABLE x` },
		func(i *SummaryInput, s *SummaryStage) { i.Namespace = "" },
		func(i *SummaryInput, s *SummaryStage) { s.Values.Catalog = "other" },
	} {
		in, s := summaryFixture()
		mutate(&in, &s)
		f := &summaryFake{}
		if _, err := StageCountSummary(context.Background(), f, in, s, func(string) error { return nil }); err == nil || len(f.sql) != 0 {
			t.Fatal(err, f.sql)
		}
	}
}

func TestSummaryStagingNeverRetriesOrPublishesAfterFailure(t *testing.T) {
	for fail := 1; fail <= 6; fail++ {
		in, s := summaryFixture()
		f := &summaryFake{fail: fail}
		out, err := StageCountSummary(context.Background(), f, in, s, func(string) error { return nil })
		if err == nil || len(f.sql) != fail || len(out.Queries) != fail {
			t.Fatal(out, err)
		}
	}
	for _, invalid := range []string{"1", "null", "1.5", `"0"`} {
		in, s := summaryFixture()
		f := &summaryFake{invalid: invalid}
		_, err := StageCountSummary(context.Background(), f, in, s, func(string) error { return nil })
		if err == nil || len(f.sql) != 2 {
			t.Fatal(invalid, err, f.sql)
		}
	}
	in, s := summaryFixture()
	f := &summaryFake{}
	_, err := StageCountSummary(context.Background(), f, in, s, func(string) error { return errors.New("receipt store unavailable") })
	if err == nil || len(f.sql) != 1 {
		t.Fatal(err)
	}
	f = &summaryFake{}
	if _, err = StageCountSummary(context.Background(), f, in, s, nil); err == nil || len(f.sql) != 0 {
		t.Fatal(err)
	}
}

func TestSummaryMultiSourceScopesAndCanonicalBinding(t *testing.T) {
	in, stage := summaryFixture()
	in.Sources[0].Collection = "first"
	same := in.Sources[0]
	same.Collection = "second'quoted"
	other := in.Sources[0]
	other.Collection, other.Table.Table, other.SnapshotID = "third", "other_source", 22
	in.Sources = append(in.Sources, same, other)
	statements, err := summaryStatements(in, stage)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(statements[0], "FOR VERSION AS OF") != 2 || strings.Count(statements[0], "UNION ALL") != 1 ||
		!strings.Contains(statements[0], "collection IN ('first','second''quoted')") {
		t.Fatal("shared cut scanned twice or scopes broadened", statements[0])
	}
	proof := strings.Repeat("a", 64)
	want, err := SummaryBinding(in, stage, proof)
	if err != nil {
		t.Fatal(err)
	}
	in.Sources[0], in.Sources[2] = in.Sources[2], in.Sources[0]
	got, err := SummaryBinding(in, stage, proof)
	if err != nil || got != want {
		t.Fatal("order changed immutable binding", got, want, err)
	}
	in.Sources[0].SnapshotID++
	got, err = SummaryBinding(in, stage, proof)
	if err != nil || got == want {
		t.Fatal("snapshot change did not change binding", err)
	}
	for _, mutate := range []func(*SummaryInput){
		func(i *SummaryInput) { i.Sources = nil },
		func(i *SummaryInput) { i.Sources[1].Collection = i.Sources[0].Collection },
		func(i *SummaryInput) { i.Sources[1].Collection = "" },
		func(i *SummaryInput) { i.Sources[1].Table.Catalog = "other" },
		func(i *SummaryInput) { i.Sources[1].SnapshotID = 0 },
		func(i *SummaryInput) { i.Sources[1].Collection = "bad\x00scope" },
	} {
		bad := in
		bad.Sources = append([]SummarySource(nil), in.Sources...)
		mutate(&bad)
		f := &summaryFake{}
		if _, err = StageCountSummary(context.Background(), f, bad, stage, func(string) error { return nil }); err == nil || len(f.sql) != 0 {
			t.Fatal("invalid source set reached engine", err)
		}
	}
}

func TestSummaryThousandCollectionsSharePhysicalScans(t *testing.T) {
	in, stage := summaryFixture()
	source := in.Sources[0]
	in.Sources = nil
	for i := 0; i < 1000; i++ {
		s := source
		s.Collection, s.Table.Table = fmt.Sprintf("collection_%04d", i), fmt.Sprintf("shard_%d", i%8)
		in.Sources = append(in.Sources, s)
	}
	statements, err := summaryStatements(in, stage)
	if err != nil || strings.Count(statements[0], "FOR VERSION AS OF") != 8 || strings.Count(statements[0], "collection_") != 1000 {
		t.Fatal("compiler lost coverage or multiplied scans", err)
	}
}
