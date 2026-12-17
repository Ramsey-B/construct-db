package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/lakerecords"
)

// Fixed P1 hypothesis: bounded discovery profiles do not limit exact raw-query
// field coverage. Ambiguity on a used path (including ancestors/all array
// elements/join and sum inputs) still rejects the ENTIRE answer before filtering.
// Run once plus one unchanged confirmation; zero wrong or partial answers.
func TestLakeQueryFieldCoverage(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, s, a, c := queueFixture(t)
	fields := map[string]lakerecords.QueryField{
		"key":       {Path: []string{"key"}, Type: "string"},
		"amount":    {Path: []string{"amount"}, Type: "integer"},
		"nested":    {Path: []string{"parent", "key"}, Type: "string"},
		"odd":       {Path: []string{"a.b", "/~[]'"}, Type: "string"},
		"zero":      {Path: []string{"parent", "0"}, Type: "string"},
		"name":      {Array: []string{"items"}, Path: []string{"name"}, Type: "string"},
		"version":   {Array: []string{"items"}, Path: []string{"version"}, Type: "integer"},
		"root_name": {Array: []string{}, Path: []string{"name"}, Type: "string"},
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: fields}}}
	reader := lakeQueryReader(t, a, warehouse)
	limits := lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20}
	base := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}
	var padding strings.Builder
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&padding, `"padding%d":%d,`, i, i)
	}
	wide := `{` + padding.String() + `"key":"match","amount":9007199254740993,"items":[{"name":"editor","version":8},{"name":"editor","version":8}],"a.b":{"/~[]'":"ok"},"parent":{"key":"child","0":"literal"}}`
	deep := `{"ignored":` + strings.Repeat(`[`, 40) + `0` + strings.Repeat(`]`, 40) + `,"key":"match","amount":7,"items":[{"name":"editor","version":7},{"name":"other","version":8}]}`
	longPath := `{"` + strings.Repeat("x", 2100) + `":0,"key":"match","amount":9}`
	raw := map[string]map[string]string{c.CollectionID: {"wide": wide, "deep": deep, "long-path": longPath}}
	var writes []lakerecords.Write
	for id, data := range raw[c.CollectionID] {
		writes = append(writes, newQueueWrite(t, a, c, id, data))
	}
	publishQueue(t, a, writes...)
	for _, w := range writes {
		record, err := s.Get(ctx, w.Key)
		if err != nil || record.Profile.Complete || string(record.Raw) != string(w.Raw) {
			t.Fatalf("fixture must preserve raw with incomplete discovery profile: %v", err)
		}
	}
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	plans := []lakerecords.QueryPlan{base}
	for _, preds := range [][]lakerecords.QueryPredicate{
		{lakeEq("left", "key", `"match"`)}, {lakeEq("left", "key", `"absent"`)},
		{lakeEq("left", "nested", `"child"`)}, {lakeEq("left", "odd", `"ok"`)}, {lakeEq("left", "zero", `"literal"`)},
		{{Side: "left", Field: "nested", Op: "missing"}}, {{Side: "left", Field: "nested", Op: "null"}},
		{lakeEq("left", "name", `"editor"`), lakeEq("left", "version", `8`)},
	} {
		p := base
		p.Predicates = preds
		plans = append(plans, p)
	}
	sum := base
	sum.Mode, sum.SumField = "sum", "amount"
	plans = append(plans, sum)
	for i, p := range plans {
		got, err := reader.Execute(ctx, cut, cat, p, limits)
		want := queryOracle(t, raw, cat, p)
		if err != nil || !got.Complete || got.Count != want.Count || !reflect.DeepEqual(got.Records, want.Records) || !reflect.DeepEqual(got.Sum, want.Sum) {
			t.Fatalf("wide/deep oracle %d: got %+v want %+v err=%v", i, got, want, err)
		}
	}
	// Remove these fixtures so each ambiguity case has an independent expected
	// result. Held snapshots must still return their original exact answer.
	writes = nil
	for id := range raw[c.CollectionID] {
		w := newQueueWrite(t, a, c, id, `{}`)
		w.Delete, w.Raw = true, nil
		writes = append(writes, w)
	}
	publishQueue(t, a, writes...)
	for _, tc := range []struct {
		name, raw, field, op, value string
		blocked                     bool
		count                       int64
	}{
		{"unrelated duplicate", `{"ignored":1,"ignored":2,"key":"match"}`, "key", "eq", `"match"`, false, 1},
		{"unrelated nested duplicate", `{"parent":{"noise":1,"noise":2,"key":"child"}}`, "nested", "eq", `"child"`, false, 1},
		{"unrelated duplicate missing", `{"ignored":1,"ignored":2}`, "nested", "missing", ``, false, 1},
		{"unrelated duplicate null", `{"ignored":1,"ignored":2,"parent":{"key":null}}`, "nested", "null", ``, false, 1},
		{"array not object", `{"ignored":1,"ignored":2,"parent":["literal"]}`, "zero", "missing", ``, false, 1},
		{"queried duplicate", `{"key":"first","key":"second"}`, "key", "eq", `"absent"`, true, 0},
		{"escaped duplicate", `{"key":"first","\u006bey":"second"}`, "key", "missing", ``, true, 0},
		{"ambiguous ancestor", `{"parent":{"key":null},"parent":{}}`, "nested", "null", ``, true, 0},
		{"duplicate after profile truncation", `{` + padding.String() + `"key":"first","key":"second"}`, "key", "eq", `"absent"`, true, 0},
		{"odd key ambiguity", `{"a.b":{"/~[]'":"first","/~[]'":"second"}}`, "odd", "eq", `"absent"`, true, 0},
		{"ambiguous container", `{"items":[],"items":[{"name":"editor"}]}`, "name", "eq", `"absent"`, true, 0},
		{"ambiguous nonmatching element", `{"items":[{"name":"editor"},{"name":"first","name":"second"}]}`, "name", "eq", `"editor"`, true, 0},
		{"unrelated element duplicate", `{"items":[{"noise":1,"noise":2,"name":"editor"}]}`, "name", "eq", `"editor"`, false, 1},
		{"root array unrelated duplicate", `[{"noise":1,"noise":2,"name":"editor"}]`, "root_name", "eq", `"editor"`, false, 1},
		{"root array ambiguity", `[{"name":"first","name":"second"}]`, "root_name", "eq", `"absent"`, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publishQueue(t, a, newQueueWrite(t, a, c, "case", tc.raw))
			current, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := base
			p.Mode = "count"
			p.Predicates = []lakerecords.QueryPredicate{{Side: "left", Field: tc.field, Op: tc.op, Value: json.RawMessage(tc.value)}}
			got, err := reader.Execute(ctx, current, cat, p, limits)
			if tc.blocked {
				if !errors.Is(err, lakerecords.ErrQueryCoverage) || got.Complete || len(got.Records) != 0 {
					t.Fatalf("ambiguous answer: %+v %v", got, err)
				}
			} else if err != nil || !got.Complete || got.Count != tc.count {
				t.Fatalf("determinate answer: %+v %v", got, err)
			}
		})
	}
	// Sum inputs and join keys require coverage even when no predicate uses them
	// and another predicate eliminates the ambiguous record.
	cat.Relations = map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "key", Right: "key"}}}}
	publishQueue(t, a, newQueueWrite(t, a, c, "case", `{"key":"a","key":"b","amount":1,"amount":2}`))
	current, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sum.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "nested", `"absent"`)}
	for _, p := range []lakerecords.QueryPlan{sum, {Relation: "self", Output: "right", Mode: "count", Predicates: sum.Predicates}} {
		if got, err := reader.Execute(ctx, current, cat, p, limits); !errors.Is(err, lakerecords.ErrQueryCoverage) || got.Complete {
			t.Fatalf("unfiltered aggregate/join coverage: %+v %v", got, err)
		}
	}
	got, err := reader.Execute(ctx, cut, cat, plans[1], limits)
	want := queryOracle(t, raw, cat, plans[1])
	if err != nil || !reflect.DeepEqual(got.Records, want.Records) {
		t.Fatalf("held field-coverage snapshot drifted: %+v %v", got, err)
	}
	t.Logf("%d wide/deep/long-path oracle plans, 15 path-ambiguity cases, sum/join scope guards and retained snapshot; warehouse=%s", len(plans), warehouse)
}

func TestLakeQueryCoverageEvidence(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, s, a, c := queueFixture(t)
	w := newQueueWrite(t, a, c, "evidence", `{"ignored":1,"ignored":2,"key":"match"}`)
	publishQueue(t, a, w)
	row, err := s.Get(ctx, w.Key)
	if err != nil {
		t.Fatal(err)
	}
	original, err := json.Marshal(row.Profile)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"key": {Path: []string{"key"}, Type: "string"}}}}}
	reader := lakeQueryReader(t, a, warehouse)
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "key", `"absent"`)}}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	table := batchState(t, warehouse).table
	// Deliberate test-only evidence corruption, not a supported bypass writer.
	// Identity, payload revision, raw bytes and their digest remain unchanged.
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
	}{
		{"unknown reason", func(p map[string]any) { p["incomplete_reasons"] = []string{"future_failure"} }},
		{"unicode failure", func(p map[string]any) { p["incomplete_reasons"] = []string{"invalid_unicode_escape"} }},
		{"utf8 failure", func(p map[string]any) { p["incomplete_reasons"] = []string{"invalid_utf8"} }},
		{"invalid JSON", func(p map[string]any) { p["incomplete_reasons"] = []string{"invalid_json"} }},
		{"unchecked byte budget", func(p map[string]any) { p["incomplete_reasons"] = []string{"record_bytes_budget"} }},
		{"unchecked record budget", func(p map[string]any) { p["incomplete_reasons"] = []string{"record_count_budget"} }},
		{"empty reasons", func(p map[string]any) { p["incomplete_reasons"] = []string{} }},
		{"null reasons", func(p map[string]any) { p["incomplete_reasons"] = nil }},
		{"nonstring reason", func(p map[string]any) { p["incomplete_reasons"] = []any{true} }},
		{"mixed reasons", func(p map[string]any) {
			p["incomplete_reasons"] = []string{"record_field_budget", "invalid_unicode_escape"}
		}},
		{"missing flag", func(p map[string]any) { delete(p, "coverage_complete") }},
		{"unknown version", func(p map[string]any) { p["version"] = "future-version" }},
		{"wrong source revision", func(p map[string]any) { p["source"].(map[string]any)["snapshot"] = "2" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var profile map[string]any
			if err := json.Unmarshal(original, &profile); err != nil {
				t.Fatal(err)
			}
			tc.change(profile)
			b, err := json.Marshal(profile)
			if err != nil {
				t.Fatal(err)
			}
			db, err := recordOpener(warehouse)(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = db.ExecContext(ctx, "UPDATE "+table+" SET profile_json=? WHERE record_id=?", b, w.Key.RecordID)
			db.Close()
			if err != nil {
				t.Fatal(err)
			}
			cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := reader.Execute(ctx, cut, cat, plan, limits); !errors.Is(err, lakerecords.ErrQueryCoverage) || got.Complete || len(got.Records) != 0 {
				t.Fatalf("invalid evidence authorized empty result: %+v %v", got, err)
			}
		})
	}
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE "+table+" SET profile_json=? WHERE record_id=?", original, w.Key.RecordID)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	// Actual raw Unicode error, not just a forged reason. It remains retrievable
	// byte-for-byte, but it cannot be queried through a lossy decoded string.
	invalid := newQueueWrite(t, a, c, "unicode", `{"ignored":"\ud800","key":"match"}`)
	publishQueue(t, a, invalid)
	stored, err := s.Get(ctx, invalid.Key)
	if err != nil || string(stored.Raw) != string(invalid.Raw) {
		t.Fatalf("raw Unicode retrieval: %v", err)
	}
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := reader.Execute(ctx, cut, cat, plan, limits); err == nil || got.Complete || len(got.Records) != 0 {
		t.Fatalf("lossy Unicode interpretation accepted: %+v %v", got, err)
	}
	t.Logf("13 malformed/unsupported coverage-evidence cases and actual unpaired-surrogate raw payload reject; warehouse=%s", warehouse)
}
