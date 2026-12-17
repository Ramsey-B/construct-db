package trino

import (
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestQueryPlanValidation(t *testing.T) {
	cat, _, cases := querytest.PlanFixture()
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	for name := range cat.Collections {
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, SnapshotID: 17}
	}
	for _, tc := range cases {
		if _, err := CompileQuery(in, tc.Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20}); err != nil {
			t.Fatal(tc.Name, err)
		}
	}
	counted := cases[1].Plan
	counted.ArrayMatches = 2
	counted.GroupBy = []string{"label"}
	program, err := CompileQuery(in, counted, queryspec.Limits{Rows: 100, Bytes: 1 << 20})
	if err != nil || !strings.Contains(program.Summary, "HAVING count(*)=2") {
		t.Fatalf("missing position count: %v", err)
	}
	for _, mutate := range []func(*queryspec.Plan){
		func(p *queryspec.Plan) { p.Relations = []string{"ownership", "membership", "asset_team"} },
		func(p *queryspec.Plan) { p.Relations = []string{"ownership", "ownership"} },
		func(p *queryspec.Plan) { p.Relations = []string{"unapproved"} },
		func(p *queryspec.Plan) { p.Mode = "sql" },
		func(p *queryspec.Plan) { p.SumField = "cost" },
		func(p *queryspec.Plan) { p.GroupBy = []string{"user"} },
		func(p *queryspec.Plan) { p.GroupBy = []string{"label", "label"} },
		func(p *queryspec.Plan) {
			p.Predicates = []queryspec.Predicate{{Side: "other", Field: "x", Op: "eq", Value: []byte(`"a"`)}}
		},
	} {
		p := cases[0].Plan
		mutate(&p)
		if _, err := CompileQuery(in, p, queryspec.Limits{Rows: 100, Bytes: 1 << 20}); !errors.Is(err, queryspec.ErrPlan) {
			t.Fatal(p, err)
		}
	}
	s := in.Sources["assets"]
	s.SnapshotID = -1
	in.Sources["assets"] = s
	if _, err := CompileQuery(in, cases[0].Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20}); !errors.Is(err, queryspec.ErrPlan) {
		t.Fatal("negative snapshot accepted")
	}
	s.SnapshotID = 0
	in.Sources["assets"] = s
	program, err = CompileQuery(in, cases[0].Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20})
	if err != nil || strings.Contains(program.Summary, `"lake"."test"."assets"`) {
		t.Fatal("empty source fell forward", err)
	}
}
