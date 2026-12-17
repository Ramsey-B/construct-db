package records

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func arrayEqualityPlan(t *testing.T, s *Store, path, value string) Plan {
	t.Helper()
	f, parent := groupFields(t, s, path)
	return planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: leaf(f, "eq", value)}})
}

func TestArrayOptimizerCorrelationAndLifecycle(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "split", `{"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	archive(t, s, cfg)
	put(t, s, "t", "same", `{"groups":[{"name":"Finance","role":"Admin"},{"name":"Finance","role":"Admin"}]}`)
	archive(t, s, cfg)
	put(t, s, "t", "negative", `{"groups":[{"name":"Sales","role":"User"}]}`)
	negative := archive(t, s, cfg)
	for id, raw := range map[string]string{"empty": `{"groups":[]}`, "null": `{"groups":null}`, "missing": `{}`, "object": `{"groups":{"name":"Finance","role":"Admin"}}`} {
		put(t, s, "t", id, raw)
	}
	archive(t, s, cfg)
	role, parent := groupFields(t, s, `$["groups"][*]["role"]`)
	name := Field{FieldID: fieldID("t", role.CohortID, `$["groups"][*]["name"]`)}
	condition := &Predicate{And: []*Predicate{leaf(name, "eq", `"Finance"`), leaf(role, "eq", `"Admin"`)}}
	p := planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: condition}})
	train(t, s, p)
	optimizePasses(t, s, 10)
	result := compareReadRoutes(t, s, p)
	if *result.Count != 1 || result.ParquetFilesPruned != 2 || result.ParquetFiles != 2 {
		t.Fatalf("correlation or pruning wrong: %+v", result)
	}
	// Both values occur in split, but not in the same element. Its file must be
	// retained; only the exact executor can reject the record.
	path := strings.TrimSuffix(negative.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, p)
	if err := os.Rename(path+".hidden", path); err != nil {
		t.Fatal(err)
	}
	for _, where := range []*Predicate{
		{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: &Predicate{Or: []*Predicate{leaf(name, "eq", `"Nobody"`), leaf(role, "eq", `"Superuser"`)}}}},
		{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: &Predicate{Or: []*Predicate{leaf(name, "eq", `"Nobody"`), leaf(role, "missing", "")}}}},
		{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: &Predicate{Not: leaf(role, "eq", `"Admin"`)}}},
		{ArrayNone: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: condition}},
		{Not: p.Where},
		{Or: []*Predicate{p.Where, leaf(parent, "is_null", "")}},
	} {
		compareReadRoutes(t, s, planCount(where))
	}
	none := planCount(&Predicate{ArrayNone: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: condition}})
	if out := compareReadRoutes(t, s, none); out.ParquetFilesPruned != 0 {
		t.Fatal("array_none used a positive membership proof", out)
	}
	for _, agg := range []*Aggregate{nil, {Op: "element_count", ArrayFieldID: parent.FieldID, Where: condition}, {Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: role.FieldID, Where: leaf(name, "eq", `"Finance"`)}} {
		q := p
		q.Aggregate = agg
		compareReadRoutes(t, s, q)
	}
	put(t, s, "t", "negative", `{"groups":[{"name":"Finance","role":"Admin"}]}`)
	if out := compareReadRoutes(t, s, p); *out.Count != 2 || out.OverlayRecords != 1 {
		t.Fatal(out)
	}
	archive(t, s, cfg)
	compareReadRoutes(t, s, p)
	if _, err := s.Write(context.Background(), "t", []Input{{RecordID: "same"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, p)
	archive(t, s, cfg)
	cfg.HistoryRetention = 0
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, p)
	optimizePasses(t, s, 10)
	compareReadRoutes(t, s, p)
	put(t, s, "t", "same", `{"groups":[{"name":"Finance","role":"Admin"}]}`)
	compareReadRoutes(t, s, p)
}

func TestArrayOptimizerPrimitiveTypesAndLiteralKeys(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "yes", `{"tags":["true",true,1,"1",null,true],"a/b":[{"~*":"target"}],"a/b[*]":{"~*":"not-target"}}`)
	archive(t, s, cfg)
	put(t, s, "t", "no", `{"tags":[false,"false",2,null],"a/b":[{"~*":"other"}],"a/b[*]":{"~*":"target"}}`)
	archive(t, s, cfg)
	put(t, s, "t", "empty", `{"tags":[],"a/b":[]}`)
	archive(t, s, cfg)
	plans := []Plan{arrayEqualityPlan(t, s, `$["tags"][*]`, `true`), arrayEqualityPlan(t, s, `$["a/b"][*]["~*"]`, `"target"`)}
	for _, p := range plans {
		train(t, s, p)
	}
	optimizePasses(t, s, 8)
	for _, value := range []string{`true`, `false`, `"true"`, `"1"`, `"absent"`, `1`} {
		compareReadRoutes(t, s, arrayEqualityPlan(t, s, `$["tags"][*]`, value))
	}
	for _, p := range plans {
		if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 2 || *out.Count != 1 {
			t.Fatal(out)
		}
	}
	// Unknown or incompatible summary formats cannot exclude a file.
	if _, err := s.db.Exec(`UPDATE file_synopses SET format_version=1`); err != nil {
		t.Fatal(err)
	}
	if out := compareReadRoutes(t, s, plans[0]); out.ParquetFilesPruned != 0 {
		t.Fatal(out)
	}
}

func TestArrayOptimizerExpansionAndCardinalityBounds(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	large := `{"tags":[` + strings.Repeat(`true,`, 59999) + `true]}`
	put(t, s, "t", "a", large)
	put(t, s, "t", "b", large)
	archive(t, s, cfg)
	p := arrayEqualityPlan(t, s, `$["tags"][*]`, `false`)
	p.Limits.MaxArrayElements = 200000
	train(t, s, p)
	optimizePasses(t, s, 2)
	out := compareReadRoutes(t, s, p)
	if out.ParquetFilesPruned != 0 || out.ParquetFiles != 1 {
		t.Fatal("expanded over-budget summary proved absence", out)
	}
	st, err := s.Status(context.Background())
	if err != nil || st.Optimizer.Summaries != 1 || st.Optimizer.UsableSummaries != 0 {
		t.Fatalf("missing incomplete marker %+v %v", st, err)
	}
	var values []string
	for i := 0; i < 129; i++ {
		values = append(values, fmt.Sprintf(`"v%d"`, i))
	}
	put(t, s, "t", "strings", `{"tags":[`+strings.Join(values, ",")+`]}`)
	archive(t, s, cfg)
	p = arrayEqualityPlan(t, s, `$["tags"][*]`, `"absent"`)
	p.Limits.MaxArrayElements = 200000
	train(t, s, p)
	optimizePasses(t, s, 3)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 0 {
		t.Fatal("cardinality overflow used as complete set", out)
	}
}

func TestArrayOptimizerRestartAndRootCompatibility(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"value":"Linux","tags":["present"]}`)
	archive(t, s, cfg)
	root := planCount(leaf(fieldsByPath(t, s, "t")[`$["value"]`], "eq", `"absent"`))
	array := arrayEqualityPlan(t, s, `$["tags"][*]`, `"absent"`)
	train(t, s, root)
	train(t, s, array)
	optimizePasses(t, s, 3)
	var old, new int
	if err = s.db.QueryRow(`SELECT count(*) FILTER(WHERE format_version=1),count(*) FILTER(WHERE format_version=2) FROM file_synopses`).Scan(&old, &new); err != nil || old != 1 || new != 1 {
		t.Fatalf("summary versions %d/%d: %v", old, new, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	enableOptimizer(t, s)
	for _, p := range []Plan{root, array} {
		if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 || *out.Count != 0 {
			t.Fatal(out)
		}
	}
}

func TestArrayOptimizerRootPayloadAndHistory(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "history", `["target"]`)
	put(t, s, "t", "history", `["other"]`)
	archive(t, s, cfg) // Both revisions belong to the file's conservative summary.
	put(t, s, "t", "bool", `[true,false,null]`)
	archive(t, s, cfg)
	put(t, s, "t", "object", `{"0":"target"}`)
	archive(t, s, cfg)
	p := arrayEqualityPlan(t, s, `$[*]`, `"target"`)
	train(t, s, p)
	optimizePasses(t, s, 4)
	if out := compareReadRoutes(t, s, p); *out.Count != 0 || out.ParquetFiles != 1 || out.ParquetFilesPruned != 2 {
		t.Fatal("history or root-array semantics", out)
	}
	cfg.HistoryRetention = 0
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	optimizePasses(t, s, 4)
	if out := compareReadRoutes(t, s, p); *out.Count != 0 || out.ParquetFiles != 0 {
		t.Fatal("retention didn't refresh summaries", out)
	}
}
