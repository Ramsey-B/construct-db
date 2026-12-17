package lakerecords

import (
	"context"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestTypedArrayPhysicalShapes(t *testing.T) {
	for _, tc := range []struct {
		name, raw, value string
		fields           []QueryField
		selected         int
		op               string
	}{
		{"primitive-int64", `[1,9007199254740993,null]`, `9007199254740993`, []QueryField{{Array: []string{}, Path: []string{}, Type: "integer"}}, 0, "eq"},
		{"primitive-null", `[null,"yes"]`, ``, []QueryField{{Array: []string{}, Path: []string{}, Type: "string"}}, 0, queryspec.OpNull},
		{"four-ancestors", `[[[[{"v":"yes"}]]]]`, `"yes"`, []QueryField{{Array: []string{}, Nested: [][]string{{}, {}, {}}, Path: []string{"v"}, Type: "string"}}, 0, "eq"},
		{"literal-member-first", `{"a.b":[{"x/y":"yes"}],"a":{"b":[{"x/y":"no"}]}}`, `"yes"`, []QueryField{{Array: []string{"a.b"}, Path: []string{"x/y"}, Type: "string"}, {Array: []string{"a", "b"}, Path: []string{"x/y"}, Type: "string"}}, 0, "eq"},
		{"literal-member-second", `{"a.b":[{"x/y":"no"}],"a":{"b":[{"x/y":"yes"}]}}`, `"yes"`, []QueryField{{Array: []string{"a.b"}, Path: []string{"x/y"}, Type: "string"}, {Array: []string{"a", "b"}, Path: []string{"x/y"}, Type: "string"}}, 1, "eq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := stageTestDB(t)
			p := scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: tc.fields}
			snapshot, file, _ := typedArrayFixture(t, db, p, []string{tc.raw}, 1, "c")
			cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"selected": tc.fields[tc.selected]}, ValidateTypes: true}}}
			plan := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "selected", Op: tc.op, Value: []byte(tc.value)}}}
			cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}, projectedReady: map[string]bool{"left": true}}
			q, err := compileLakeQuery(cut, cat, plan, QueryLimits{10, 4096})
			if err != nil || !q.arrayArtifactProjected {
				t.Fatal(err, q.strategy)
			}
			for i, arg := range q.args {
				if arg == snapshot.projectionArtifact.Location {
					q.args[i] = file
				}
			}
			out, err := executeLakeQuery(context.Background(), db, q, cut, plan, QueryLimits{10, 4096})
			if err != nil || !out.Complete || out.Count != 1 {
				t.Fatal(out, err)
			}
		})
	}
}
