package lakecontract

import (
	"context"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Finite HTTP-ingestion / real Iceberg+Parquet publication gate. Workers are
// stepped deterministically to expose the old/new descriptor boundary; no model
// or manually prepared source rows participate. The HTTP query/schema workflow
// and capacity gates remain separate tests.
func TestLakeTypedArrayArtifactPublication(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, db, _, a, _ := projectedQueueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, noWorkers: true}
	h.open()
	defer h.close()
	const col = "typed-array-records"
	const original = ` {"n":9007199254740993,"a":[{"x":"yes","children":[{"y":"goal"},{"y":"goal"}]}]} `
	h.write("primary", col, "one", original, false)
	h.write("primary", col, "split", `{"n":7,"a":[{"x":"yes","children":[{"y":"other"}]},{"x":"no","children":[{"y":"goal"}]}]}`, false)
	h.write("primary", "typed-array-peer", "peer", `{"domain":"red","links":[{"label":"yes","nested":[{"target":"goal"}]}]}`, false)
	h.write("primary", "typed-array-group", "group", `{"key":"red"}`, false)
	build := func() {
		t.Helper()
		idle := false
		for i := 0; i < 16; i++ {
			worked, err := a.Step(ctx)
			if err != nil {
				t.Fatal("publication", err)
			}
			if !worked {
				idle = true
				break
			}
		}
		if !idle {
			t.Fatal("write queue did not drain within finite gate")
		}
		if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
			t.Fatal(err)
		}
		built, idle := 0, false
		for i := 0; i < 16; i++ {
			worked, err := a.ProjectionArtifactStep(ctx, h.r)
			if err != nil {
				t.Fatal("typed artifact publication", err)
			}
			if !worked {
				idle = true
				break
			}
			built++
		}
		if built == 0 || !idle {
			t.Fatal("artifact queue did not drain", built, idle)
		}
		var version string
		if err := db.QueryRowContext(ctx, `SELECT a.version FROM lake_admission.projection_artifacts a JOIN lake_admission.collections c USING(namespace,scope) WHERE a.namespace=$1 AND c.collection=$2`, warehouse, col).Scan(&version); err != nil || version != queryspec.TypedArtifactVersion {
			t.Fatal("wrong publication", version, err)
		}
	}
	build()
	capture := func() lakerecords.QueryCut {
		t.Helper()
		cut, err := h.r.Capture(ctx, "acceptance-primary", []string{col, "typed-array-peer", "typed-array-group"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return cut
	}
	old := capture()
	defer h.r.ReleaseCut(context.Background(), old)
	cat := lakerecords.QueryCatalog{Tenant: "acceptance-primary", Collections: map[string]lakerecords.QueryCollection{col: {ValidateTypes: true, Fields: map[string]lakerecords.QueryField{
		"n": {Path: []string{"n"}, Type: "integer"},
		"x": {Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		"y": {Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"y"}, Type: "string"},
	}}}}
	cat.Collections["typed-array-peer"] = lakerecords.QueryCollection{ValidateTypes: true, Fields: map[string]lakerecords.QueryField{
		"label":  {Array: []string{"links"}, Path: []string{"label"}, Type: "string"},
		"target": {Array: []string{"links"}, Nested: [][]string{{"nested"}}, Path: []string{"target"}, Type: "string"},
		"domain": {Path: []string{"domain"}, Type: "string"},
	}}
	cat.Collections["typed-array-group"] = lakerecords.QueryCollection{ValidateTypes: true, Fields: map[string]lakerecords.QueryField{"key": {Path: []string{"key"}, Type: "string"}}}
	cat.Relations = map[string]lakerecords.QueryRelation{
		"members": {Left: col, Right: "typed-array-peer", KeyMode: schemacatalog.ElementTupleV1, Pairs: []lakerecords.QueryPair{{Left: "x", Right: "label"}, {Left: "y", Right: "target"}}},
		"groups":  {Left: "typed-array-peer", Right: "typed-array-group", Pairs: []lakerecords.QueryPair{{Left: "domain", Right: "key"}}},
	}
	run := func(cut lakerecords.QueryCut, wantSum, wantRaw string) {
		t.Helper()
		for _, mode := range []string{"count", "sum", "records"} {
			plan := lakerecords.QueryPlan{Collection: col, Output: "left", Mode: mode, Predicates: []lakerecords.QueryPredicate{lakeEq("left", "x", `"yes"`), lakeEq("left", "y", `"goal"`)}}
			if mode == "sum" {
				plan.SumField = "n"
			}
			out, err := h.r.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
			if err != nil || !out.Complete || out.Count != 1 || out.Strategy != "pinned_typed_array_artifact" {
				t.Fatal("typed bucket query", mode, out, err)
			}
			if mode == "sum" && (out.Sum == nil || *out.Sum != wantSum) {
				t.Fatal("exact sum", out)
			}
			if mode == "records" && (len(out.Records) != 1 || out.Records[0].ID != "one" || out.Records[0].Raw != wantRaw) {
				t.Fatal("raw bytes", out)
			}
		}
		for _, mode := range []string{"count", "sum"} {
			for _, grouped := range []bool{false, true} {
				plan := lakerecords.QueryPlan{Version: queryspec.JoinTreeV1, Collection: col, Output: col, Mode: mode, Relations: []string{"members", "groups"}}
				if mode == "sum" {
					plan.SumField = "n"
				}
				if grouped {
					plan.GroupBy = []string{"n"}
				}
				out, err := h.r.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
				if err != nil || !out.Complete || out.Strategy != "pinned_typed_array_artifact" {
					t.Fatal("bucket compound multi-join", out, err)
				}
				if grouped {
					if len(out.Groups) != 1 || out.Groups[0].Count != 1 || len(out.Groups[0].Keys) != 1 || string(out.Groups[0].Keys[0].Value) != wantSum || mode == "sum" && (out.Groups[0].Sum == nil || *out.Groups[0].Sum != wantSum) {
						t.Fatal("grouped bucket join", out)
					}
				} else if out.Count != 1 || mode == "sum" && (out.Sum == nil || *out.Sum != wantSum) {
					t.Fatal("bucket join", out)
				}
			}
		}
	}
	run(old, "9007199254740993", original)
	const replacement = `{"n":11,"a":[{"x":"yes","children":[{"y":"goal"}]}]}`
	h.write("primary", col, "one", replacement, false)
	h.write("primary", col, "split", "", true)
	build()
	current := capture()
	defer h.r.ReleaseCut(context.Background(), current)
	run(current, "11", replacement)
	run(old, "9007199254740993", original)
	var protected int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1 AND artifact_location IS NOT NULL AND until_at>clock_timestamp()`, warehouse).Scan(&protected); err != nil || protected < 2 {
		t.Fatal("artifact pins missing", protected, err)
	}
	if err := h.r.ReleaseCut(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := h.r.ReleaseCut(ctx, current); err != nil {
		t.Fatal(err)
	}
}
