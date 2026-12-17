package records

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func numericPlan(t *testing.T, s *Store, path, op, value string) Plan {
	t.Helper()
	f, _ := groupFields(t, s, path)
	return planCount(leaf(f, op, value))
}

func TestNumericOptimizerExactBoundariesAndTypes(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	for i, value := range []string{"0.123456789123456781", "0.123456789123456782", "9007199254740993", "-99999999999999999999.999999999999999999", "0"} {
		put(t, s, "t", fmt.Sprint(i), `{"n":`+value+`}`)
		archive(t, s, cfg)
	}
	put(t, s, "t", "string", `{"n":"0.123456789123456782"}`)
	put(t, s, "t", "null", `{"n":null}`)
	put(t, s, "t", "absent", `{}`)
	archive(t, s, cfg)
	p := numericPlan(t, s, `$["n"]`, "eq", "0.123456789123456782")
	train(t, s, p)
	optimizePasses(t, s, 8)
	if out := compareReadRoutes(t, s, p); *out.Count != 1 || out.ParquetFilesPruned != 5 || out.ParquetFiles != 1 {
		t.Fatal("rounded decimal or failed type pruning", out)
	}
	for _, op := range []string{"eq", "ne", "gt", "gte", "lt", "lte"} {
		for _, value := range []string{"0.123456789123456781", "0.123456789123456782", "9007199254740992", "9007199254740993", "-99999999999999999999.999999999999999999", "0", "-0.00", "1e-18"} {
			compareReadRoutes(t, s, numericPlan(t, s, `$["n"]`, op, value))
		}
	}
	q := p
	q.Aggregate = nil
	compareReadRoutes(t, s, q)
	f, _ := groupFields(t, s, `$["n"]`)
	q = p
	q.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: f.FieldID}
	compareReadRoutes(t, s, q)
	if out := compareReadRoutes(t, s, numericPlan(t, s, `$["n"]`, "eq", "123")); out.ParquetFiles != 0 || *out.Count != 0 {
		t.Fatal(out)
	}
	// A negated numeric condition also matches missing/non-numeric fields.
	if out := compareReadRoutes(t, s, planCount(&Predicate{Not: p.Where})); out.ParquetFilesPruned != 0 {
		t.Fatal("negation pruned missing values", out)
	}
	// A lexical predicate at the same path cannot consume numeric bounds.
	if out := compareReadRoutes(t, s, numericPlan(t, s, `$["n"]`, "eq", `"0.123456789123456782"`)); out.ParquetFilesPruned != 0 || *out.Count != 1 {
		t.Fatal(out)
	}
}

func TestNumericOptimizerArrayCorrelationAndLifecycle(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "split", `{"items":[{"score":9,"age":1},{"score":1,"age":9}]}`)
	archive(t, s, cfg)
	put(t, s, "t", "same", `{"items":[{"score":9,"age":9},{"score":9,"age":9}]}`)
	archive(t, s, cfg)
	put(t, s, "t", "low", `{"items":[{"score":1,"age":1}]}`)
	archive(t, s, cfg)
	for id, raw := range map[string]string{"empty": `{"items":[]}`, "null": `{"items":null}`, "missing": `{}`, "object": `{"items":{"score":9,"age":9}}`} {
		put(t, s, "t", id, raw)
	}
	archive(t, s, cfg)
	score, array := groupFields(t, s, `$["items"][*]["score"]`)
	age := Field{FieldID: fieldID("t", score.CohortID, `$["items"][*]["age"]`)}
	condition := &Predicate{And: []*Predicate{leaf(score, "gte", "8"), leaf(age, "gte", "8")}}
	p := planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: condition}})
	train(t, s, p)
	optimizePasses(t, s, 10)
	if out := compareReadRoutes(t, s, p); *out.Count != 1 || out.ParquetFiles != 2 || out.ParquetFilesPruned != 2 {
		t.Fatal("bounds invented element correlation", out)
	}
	for _, op := range []string{"eq", "ne", "gt", "gte", "lt", "lte"} {
		q := planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(score, op, "9")}})
		compareReadRoutes(t, s, q)
	}
	for _, where := range []*Predicate{
		{ArrayNone: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: condition}},
		{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: &Predicate{Or: []*Predicate{leaf(score, "gt", "10"), leaf(age, "is_null", "")}}}},
		{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: &Predicate{Not: leaf(score, "eq", "9")}}},
	} {
		compareReadRoutes(t, s, planCount(where))
	}
	q := p
	q.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: array.FieldID, Where: condition}
	if out := compareReadRoutes(t, s, q); *out.Count != 2 {
		t.Fatal(out)
	}
	q.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: array.FieldID, GroupFieldID: score.FieldID}
	compareReadRoutes(t, s, q)
	put(t, s, "t", "low", `{"items":[{"score":10,"age":10}]}`)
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
	put(t, s, "t", "same", `{"items":[{"score":9,"age":9}]}`)
	compareReadRoutes(t, s, p)
}

func TestNumericOptimizerUnsafeHistoryAmbiguityAndMalformedBounds(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "history", `{"n":1e100}`)
	put(t, s, "t", "history", `{"n":1}`)
	archive(t, s, cfg)
	p := numericPlan(t, s, `$["n"]`, "gt", "100")
	train(t, s, p)
	optimizePasses(t, s, 2)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 0 {
		t.Fatal("unsafe history used for bounds", out)
	}
	cfg.HistoryRetention = 0
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	optimizePasses(t, s, 2)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 {
		t.Fatal(out)
	}
	for _, raw := range []string{`{}`, `null`, `{"has_values":false,"min":null,"max":null}`, `{"has_values":true,"min":"10","max":"1"}`, `{"has_values":true,"min":"1/2","max":"2"}`, `{"has_values":true,"min":"1e100","max":"2e100"}`, `{"has_values":false,"min":"","max":"","extra":1}`} {
		if _, err := s.db.Exec(`UPDATE file_synopses SET tokens=? WHERE format_version=3`, raw); err != nil {
			t.Fatal(err)
		}
		if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 0 {
			t.Fatalf("malformed summary pruned a file: %s %+v", raw, out)
		}
	}
	// Numeric-looking object keys can cross heterogeneous array nodes under
	// DuckDB JSON-pointer semantics. Such a source is conservatively incomplete.
	put(t, s, "t", "key", `{"a":{"0":1}}`)
	put(t, s, "t", "array", `{"a":[2]}`)
	archive(t, s, cfg)
	p = numericPlan(t, s, `$["a"]["0"]`, "eq", "2")
	train(t, s, p)
	optimizePasses(t, s, 5)
	if out := compareReadRoutes(t, s, p); *out.Count != 1 || out.ParquetFiles < 1 {
		t.Fatal(out)
	}
}

func TestNumericOptimizerPrimitiveArraysExpansionAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "numbers", `[0.123456789123456781,0.123456789123456782,"0.123456789123456783",true,null]`)
	archive(t, s, cfg)
	p := arrayEqualityPlan(t, s, `$[*]`, `0.123456789123456783`)
	train(t, s, p)
	optimizePasses(t, s, 2)
	if out := compareReadRoutes(t, s, p); *out.Count != 0 || out.ParquetFilesPruned != 1 {
		t.Fatal(out)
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
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 {
		t.Fatal("restart lost exact bounds", out)
	}
	large := `[` + strings.Repeat(`1,`, 59999) + `1]`
	put(t, s, "t", "a", large)
	put(t, s, "t", "b", large)
	archive(t, s, cfg)
	p.Limits.MaxArrayElements = 200000
	optimizePasses(t, s, 2)
	// Oversized summaries remain unusable. Zipped execution can still process
	// the 120k-element candidate under the explicitly raised query budget.
	out := compareReadRoutes(t, s, p)
	if out.ParquetFiles != 1 || out.ParquetFilesPruned != 1 || *out.Count != 0 {
		t.Fatalf("partial expansion yielded usable bounds or wrong count: %+v", out)
	}
}

func TestNumericOptimizerHighCardinalityAndTenantIsolation(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	for i := 0; i < 129; i++ {
		put(t, s, "t", fmt.Sprint(i), fmt.Sprintf(`{"a/b":{"~n":%d}}`, i))
	}
	archive(t, s, cfg)
	put(t, s, "other", "r", `{"a/b":{"~n":1000}}`)
	archive(t, s, cfg)
	p := numericPlan(t, s, `$["a/b"]["~n"]`, "gt", "999")
	train(t, s, p)
	optimizePasses(t, s, 2)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 || *out.Count != 0 {
		t.Fatal("high cardinality or escaped keys lost bounds", out)
	}
	f := fieldsByPath(t, s, "other")[`$["a/b"]["~n"]`]
	q := Plan{PlanVersion: 1, TenantID: "other", Where: leaf(f, "gt", "999"), Aggregate: &Aggregate{Op: "record_count"}}
	if out := compareReadRoutes(t, s, q); out.ParquetFilesPruned != 0 || *out.Count != 1 {
		t.Fatal("cross-tenant bound applied", out)
	}
}
