package trino

import (
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestPreparedNativeUnnestPreservesPhysicalOrder(t *testing.T) {
	fields := []queryspec.Field{
		{Path: []string{"cost"}, Type: "integer"},
		{Array: []string{"owners"}, Path: []string{"id"}, Type: "string"},
		{Array: []string{"owners"}, Nested: [][]string{{"software"}}, Path: []string{"name"}, Type: "string"},
		{Array: []string{"owners"}, Nested: [][]string{{"unrelated"}}, Path: []string{}, Type: "boolean"},
		{Array: []string{"other"}, Path: []string{}, Type: "string"},
	}
	p := queryspec.Projection{Alias: "p_0001", Path: []string{}, Type: queryspec.CompactSubtreeProjection, Fields: fields}
	n := &preparedQueryNode{group: &p, layout: []queryspec.Projection{p}}
	q := queryExpressions{prepared: map[string]*preparedQueryNode{"source": n}}
	from, _, values, err := q.preparedWitness("source", n, map[string]queryspec.Field{"outer": fields[1], "inner": fields[2]}, nil, []string{"outer", "inner"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"UNNEST(b.p_0001_t.a0.items) AS a0(ordinal,f1_v,f1_s,a0,a1)",
		"UNNEST(a0.a0.items) AS a1(ordinal,f2_v,f2_s)",
	} {
		if !strings.Contains(from, want) {
			t.Fatal("physical field ordering/ancestry lost", from)
		}
	}
	if strings.Contains(from, "transform(") || strings.Contains(from, "a1.items") || strings.Count(from, "UNNEST(") != 2 {
		t.Fatal("wrapper or sibling expansion", from)
	}
	if !reflect.DeepEqual(values, []string{"a0.f1_v", "a1.f2_v"}) {
		t.Fatal("member bindings", values)
	}
}
