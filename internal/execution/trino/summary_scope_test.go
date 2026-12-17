package trino

import (
	"reflect"
	"strings"
	"testing"
)

func TestSummaryScopeMembershipCompiler(t *testing.T) {
	in, stage := summaryFixture()
	in.Scopes = &SummaryScopeCut{Table: TableName{"lake", "fixture", "scopes"}, SnapshotID: 19}
	in.Sources = append(in.Sources, SummarySource{Table: TableName{"lake", "fixture", "other"}, SnapshotID: 21})
	statements, err := summaryStatements(in, stage)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"source_snapshot=9007199254740993", "source_snapshot=21", "FOR VERSION AS OF 19", "source_table='occurrences'", "collection IN (SELECT collection"} {
		if !strings.Contains(statements[0], want) {
			t.Fatal("scope predicate missing", want)
		}
	}
	proof := strings.Repeat("b", 64)
	binding, _ := SummaryBinding(in, stage, proof)
	in.Sources[0], in.Sources[1] = in.Sources[1], in.Sources[0]
	reordered, err := summaryStatements(in, stage)
	rebound, _ := SummaryBinding(in, stage, proof)
	if err != nil || !reflect.DeepEqual(statements, reordered) || rebound != binding {
		t.Fatal("physical cut order changed plan", err)
	}
	for _, mutate := range []func(*SummaryInput, *SummaryStage){
		func(i *SummaryInput, s *SummaryStage) { i.Sources[0].Collection = "unbound-inline-scope" },
		func(i *SummaryInput, s *SummaryStage) { i.Sources[0] = i.Sources[1] },
		func(i *SummaryInput, s *SummaryStage) { i.Scopes.SnapshotID = 0 },
		func(i *SummaryInput, s *SummaryStage) { i.Scopes.Table.Catalog = "other" },
		func(i *SummaryInput, s *SummaryStage) { s.Values = i.Scopes.Table },
	} {
		bad := in
		scope := *in.Scopes
		bad.Scopes = &scope
		bad.Sources = append([]SummarySource(nil), in.Sources...)
		s := stage
		mutate(&bad, &s)
		if _, e := summaryStatements(bad, s); e == nil {
			t.Fatal("invalid scoped plan accepted")
		}
	}
}

func TestSummaryScopeConstantStatement(t *testing.T) {
	in := SummaryScopeInput{ControlCatalog: "control", Namespace: "generic", Tenant: "tenant'quoted", Admission: strings.Repeat("a", 64), SourceRoot: strings.Repeat("b", 64), InputRoot: strings.Repeat("c", 64), Count: 1}
	table := TableName{"lake", "fixture", "scopes"}
	first, err := summaryScopeStatement(in, table)
	if err != nil || !strings.Contains(first, "tenant='tenant''quoted'") {
		t.Fatal(first, err)
	}
	binding, _ := SummaryScopeBinding(in, table)
	in.Count = 1000000
	large, err := summaryScopeStatement(in, table)
	otherBinding, _ := SummaryScopeBinding(in, table)
	if err != nil || large != first || otherBinding == binding || len(first) > 2048 {
		t.Fatal("query grew with inventory or count absent from binding", len(first), len(large), err)
	}
	for _, mutate := range []func(*SummaryScopeInput){
		func(i *SummaryScopeInput) { i.ControlCatalog = "control; DROP TABLE x" },
		func(i *SummaryScopeInput) { i.ControlCatalog = "lake" },
		func(i *SummaryScopeInput) { i.Admission = "not-proof" },
		func(i *SummaryScopeInput) { i.InputRoot = "" },
		func(i *SummaryScopeInput) { i.Count = 0 },
		func(i *SummaryScopeInput) { i.Tenant = "x\x00" },
	} {
		bad := in
		mutate(&bad)
		if _, err := SummaryScopeBinding(bad, table); err == nil {
			t.Fatal("invalid scope reference accepted", bad)
		}
	}
}
