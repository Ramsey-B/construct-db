package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"sort"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func sortQueryGroups(groups []lakerecords.QueryGroup) {
	sort.Slice(groups, func(i, j int) bool {
		a, _ := json.Marshal(groups[i].Keys)
		b, _ := json.Marshal(groups[j].Keys)
		return string(a) < string(b)
	})
}

func assertQueryAnswer(t *testing.T, got, want lakerecords.QueryResult) {
	t.Helper()
	sortQueryGroups(got.Groups)
	if !got.Complete || got.Count != want.Count || !reflect.DeepEqual(got.Sum, want.Sum) || !reflect.DeepEqual(got.Records, want.Records) || !reflect.DeepEqual(got.Groups, want.Groups) {
		t.Fatalf("got %+v want %+v", got, want)
	}
}

func TestLakeQueryShapes(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, control, s, _, c := queueFixture(t)
	s, err := s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	col := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "orders"}
	people := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "customers"}
	for _, collection := range []jsonprofile.Collection{col, people} {
		if err = s.EnsureCollection(ctx, collection); err != nil {
			t.Fatal(err)
		}
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{
		"orders": {Fields: map[string]lakerecords.QueryField{
			"region": {Path: []string{"region"}, Type: "string"}, "flag": {Path: []string{"flag"}, Type: "boolean"}, "n": {Path: []string{"n"}, Type: "integer"}, "owner": {Path: []string{"owner"}, Type: "string"},
			"department": {Array: []string{"departments"}, Path: []string{"name"}, Type: "string"},
			"product":    {Array: []string{"departments"}, Nested: [][]string{{"products"}}, Path: []string{"name"}, Type: "string"},
			"version":    {Array: []string{"departments"}, Nested: [][]string{{"products"}}, Path: []string{"version"}, Type: "string"},
			"code":       {Array: []string{"departments"}, Nested: [][]string{{"products"}, {"tags"}}, Path: []string{}, Type: "string"},
		}}, "customers": {Fields: map[string]lakerecords.QueryField{"owner": {Path: []string{"owner"}, Type: "string"}, "region": {Path: []string{"region"}, Type: "string"}}},
	}, Relations: map[string]lakerecords.QueryRelation{"customer": {Left: "orders", Right: "customers", Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "owner"}}}},
	}
	raw := map[string]map[string]string{"orders": {
		"a": ` {"region":"west","flag":true,"n":9007199254740993,"owner":"u","departments":[{"name":"sales","products":[{"name":"editor","version":"8","tags":["good","good"]},{"name":"editor","version":"8"}]}]} `,
		"b": `{"region":"west","flag":true,"n":9223372036854775807,"owner":"u","departments":[{"name":"sales","products":[{"name":"editor","version":"7"},{"name":"other","version":"8"}]}]}`,
		"c": `{"region":"east","flag":false,"n":-2,"owner":"u","departments":[{"name":"sales","products":[{"name":"other","version":"8"}]},{"name":"other","products":[{"name":"editor","version":"8","tags":["good"]}]}]}`,
		"d": `{"region":null,"n":0,"departments":[]}`,
		"e": `{"n":7,"flag":null,"departments":[null,{"name":"sales","products":[null,{}, {"name":"editor","version":null}]}]}`,
		"f": `{"region":"null","flag":false,"n":7,"departments":{"name":"sales","products":[{"name":"editor","version":"8"}]}}`,
	}, "customers": {"u1": `{"owner":"u","region":"north"}`, "u2": `{"owner":"u","region":"north"}`}}
	for name, records := range raw {
		var writes []lakerecords.Write
		for id, b := range records {
			writes = append(writes, newQueueWrite(t, a, jsonprofile.Collection{TenantID: c.TenantID, CollectionID: name}, id, b))
		}
		publishQueue(t, a, writes...)
	}
	base := lakerecords.QueryPlan{Collection: "orders", Output: "left", Mode: "count", GroupBy: []string{"region"}}
	plans := []lakerecords.QueryPlan{base}
	for _, keys := range [][]string{{"region", "flag"}, {"flag"}, {"n"}} {
		p := base
		p.GroupBy = keys
		plans = append(plans, p)
	}
	p := base
	p.Mode = "sum"
	p.SumField = "n"
	plans = append(plans, p)
	p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "region", `"absent"`)}
	plans = append(plans, p)
	p = base
	p.Collection = ""
	p.Relation = "customer"
	plans = append(plans, p)
	p.Mode = "sum"
	p.SumField = "n"
	plans = append(plans, p)
	p.Mode = "count"
	p.SumField = ""
	p.Output = "right"
	plans = append(plans, p)
	nested := []lakerecords.QueryPredicate{lakeEq("left", "department", `"sales"`), lakeEq("left", "product", `"editor"`), lakeEq("left", "version", `"8"`)}
	p = base
	p.Predicates = nested
	plans = append(plans, p)
	p.Mode = "records"
	p.GroupBy = nil
	plans = append(plans, p)
	p.Predicates = append(append([]lakerecords.QueryPredicate{}, nested...), lakeEq("left", "code", `"good"`))
	plans = append(plans, p)
	p = base
	p.Predicates = []lakerecords.QueryPredicate{{Side: "left", Field: "version", Op: "null"}}
	plans = append(plans, p)
	p.Predicates = []lakerecords.QueryPredicate{{Side: "left", Field: "version", Op: "missing"}}
	plans = append(plans, p)
	limits := lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20}
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{"orders", "customers"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	check := func(reader *lakerecords.QueryReader, cut lakerecords.QueryCut, raw map[string]map[string]string) {
		t.Helper()
		for i, p := range plans {
			got, e := reader.Execute(ctx, cut, cat, p, limits)
			if e != nil {
				t.Fatalf("plan %d: %v", i, e)
			}
			assertQueryAnswer(t, got, queryOracle(t, raw, cat, p))
		}
	}
	check(reader, cut, raw)
	baseline := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{RawBaseline: true})
	baselineCut, err := baseline.Capture(ctx, c.TenantID, []string{"orders", "customers"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	check(baseline, baselineCut, raw)
	for _, lim := range []lakerecords.QueryLimits{{Rows: 1, Bytes: 1 << 20}, {Rows: 100, Bytes: 1}} {
		got, e := reader.Execute(ctx, cut, cat, base, lim)
		if !errors.Is(e, lakerecords.ErrQueryBudget) || got.Complete || len(got.Groups) != 0 {
			t.Fatalf("partial groups: %+v %v", got, e)
		}
	}
	changed := newQueueWrite(t, a, col, "a", `{"region":"changed","n":11,"flag":false,"owner":"u"}`)
	deleted := newQueueWrite(t, a, col, "d", `{}`)
	deleted.Raw = nil
	deleted.Delete = true
	publishQueue(t, a, changed, deleted)
	check(reader, cut, raw)
	raw["orders"]["a"] = string(changed.Raw)
	delete(raw["orders"], "d")
	fresh, err := reader.Capture(ctx, c.TenantID, []string{"orders", "customers"}, []lakerecords.ReadAfter{{Key: changed.Key, OperationID: changed.OperationID}, {Key: deleted.Key, OperationID: deleted.OperationID}})
	if err != nil {
		t.Fatal(err)
	}
	check(reader, fresh, raw)
	// Mismatched grouping types cannot be silently omitted or mixed with null.
	publishQueue(t, a, newQueueWrite(t, a, col, "mismatch", `{"region":5,"n":1}`))
	badCut, _ := reader.Capture(ctx, c.TenantID, []string{"orders"}, nil)
	if got, e := reader.Execute(ctx, badCut, cat, base, limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatalf("group mismatch: %+v %v", got, e)
	}
	// An ambiguity in a nonmatching nested element must still invalidate the
	// field's scope, including when a root predicate would eliminate every row.
	for _, b := range []string{
		`{"departments":[{"name":"other","products":[{"name":"x","name":"y","version":"7"}]}]}`,
		`{"departments":[{"name":"other","products":[],"products":[{"name":"editor","version":"8"}]}]}`,
		`{"departments":[{"name":"other","products":[{"name":"editor","version":"8","tags":[],"tags":["good"]}]}]}`,
	} {
		publishQueue(t, a, newQueueWrite(t, a, col, "ambiguous", b))
		badCut, _ = reader.Capture(ctx, c.TenantID, []string{"orders"}, nil)
		p := lakerecords.QueryPlan{Collection: "orders", Output: "left", Mode: "count", Predicates: append(append([]lakerecords.QueryPredicate{}, nested...), lakeEq("left", "code", `"good"`), lakeEq("left", "region", `"absent"`))}
		if got, e := reader.Execute(ctx, badCut, cat, p, limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
			t.Fatalf("nested ambiguity: %+v %v", got, e)
		}
	}
	t.Logf("%d grouped/nested oracle plans: typed/raw, held and fresh cuts; budgets, mismatches, parent/child correlation and nested ambiguity guards; warehouse=%s", len(plans), warehouse)
}

func TestLakeNestedRootArrays(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, _, a, c := queueFixture(t)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{
		"parent": {Array: []string{}, Path: []string{"name"}, Type: "string"},
		"value":  {Array: []string{}, Nested: [][]string{{"groups"}, {}, {}}, Path: []string{}, Type: "string"},
	}}}}
	raw := map[string]map[string]string{c.CollectionID: {
		"yes":   `[{"name":"wanted","groups":[[["target","target"]]]}]`,
		"no":    `[{"name":"wanted","groups":[[["other"]]]},{"name":"other","groups":[[["target"]]]}]`,
		"empty": `[{"name":"wanted","groups":[]}]`,
		"wrong": `{"name":"wanted","groups":[[["target"]]]}`,
	}}
	var writes []lakerecords.Write
	for id, b := range raw[c.CollectionID] {
		writes = append(writes, newQueueWrite(t, a, c, id, b))
	}
	publishQueue(t, a, writes...)
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "parent", `"wanted"`), lakeEq("left", "value", `"target"`)}}
	got, err := reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	assertQueryAnswer(t, got, queryOracle(t, raw, cat, p))
	if got.Count != 1 {
		t.Fatal("cross-parent correlation lost")
	}
	t.Logf("four-level root/object/array nesting preserves parent correlation and raw bytes; warehouse=%s", warehouse)
}
