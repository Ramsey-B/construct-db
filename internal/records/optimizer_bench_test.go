package records

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// Clustered selective equality plus a correlated array predicate. The fixture
// deliberately provides file-level separation; mixed files may gain nothing.
func BenchmarkSelectiveFilePruning(b *testing.B) {
	benchmarkFilePruning(b, false, false)
}

func BenchmarkArrayFilePruning(b *testing.B) {
	benchmarkFilePruning(b, true, false)
}

func BenchmarkNumericFilePruning(b *testing.B) { benchmarkFilePruning(b, false, true) }

func benchmarkFilePruning(b *testing.B, arrayOnly, numeric bool) {
	s, err := Open(filepath.Join(b.TempDir(), "catalog.duckdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	cfg := ExportConfig{Destination: filepath.Join(b.TempDir(), "batches"), MaxRows: 32, MaxBytes: 64 * 1024 * 1024}
	for file := 0; file < 32; file++ {
		groupName := "Finance"
		if arrayOnly && file != 0 {
			groupName = "Sales"
		}
		platform := "Linux"
		if file == 0 {
			platform = "Windows"
		}
		var inputs []Input
		for row := 0; row < 32; row++ {
			role := "User"
			if row%4 == 0 {
				role = "Admin"
			}
			data := fmt.Sprintf(`{"platform":%q,"padding":%q,"groups":[{"name":%q,"role":%q},{"name":"Other","role":"Admin"}]}`, platform, strings.Repeat("x", 4096), groupName, role)
			if numeric {
				data = fmt.Sprintf(`{"score":%d,%s`, file*32+row, data[1:])
			}
			inputs = append(inputs, Input{RecordID: fmt.Sprintf("%03d-%03d", file, row), Data: json.RawMessage(data)})
		}
		if _, err = s.Write(ctx, "bench", inputs, false, ""); err != nil {
			b.Fatal(err)
		}
		if _, err = s.Flush(ctx, cfg); err != nil {
			b.Fatal(err)
		}
	}
	cat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "bench", Limit: 200})
	if err != nil {
		b.Fatal(err)
	}
	ids := map[string]string{}
	for _, f := range cat.Fields {
		ids[f.Path] = f.FieldID
	}
	p := Plan{PlanVersion: 1, TenantID: "bench", Aggregate: &Aggregate{Op: "record_count"}, Where: &Predicate{And: []*Predicate{
		{FieldID: ids[`$["platform"]`], Op: "eq", Value: json.RawMessage(`"Windows"`)},
		{ArrayAny: &ArrayPredicate{ArrayFieldID: ids[`$["groups"]`], Where: &Predicate{And: []*Predicate{
			{FieldID: ids[`$["groups"][*]["name"]`], Op: "eq", Value: json.RawMessage(`"Finance"`)},
			{FieldID: ids[`$["groups"][*]["role"]`], Op: "eq", Value: json.RawMessage(`"Admin"`)},
		}}}},
	}}}
	if numeric {
		p.Where.And[0] = &Predicate{FieldID: ids[`$["score"]`], Op: "gte", Value: json.RawMessage(`992`)}
	}
	if arrayOnly {
		p.Where = p.Where.And[1]
	}
	if err = s.ConfigureOptimizer(OptimizerConfig{Enabled: true, MinQueries: 3}); err != nil {
		b.Fatal(err)
	}
	training := p
	builds := 64
	if !arrayOnly {
		training.Where = p.Where.And[0]
		builds = 32
	}
	for i := 0; i < 3; i++ {
		if _, err = s.ExecuteQuery(ctx, training); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < builds; i++ {
		if err = s.Optimize(ctx); err != nil {
			b.Fatal(err)
		}
	}
	for _, mode := range []string{"heads", "parquet-unindexed", "parquet-indexed"} {
		b.Run(mode, func(b *testing.B) {
			readMode := "parquet"
			if mode == "heads" {
				readMode = "heads"
			}
			if err = s.SetQueryReadMode(readMode); err != nil {
				b.Fatal(err)
			}
			if err = s.ConfigureOptimizer(OptimizerConfig{Enabled: mode == "parquet-indexed", MinQueries: 3}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var out QueryResult
			for i := 0; i < b.N; i++ {
				out, err = s.ExecuteQuery(ctx, p)
				if err != nil {
					b.Fatal(err)
				}
				if out.Count == nil || *out.Count != 8 {
					b.Fatalf("incorrect answer: %+v", out)
				}
			}
			b.ReportMetric(float64(out.ParquetFiles), "files/op")
			b.ReportMetric(float64(out.ParquetFilesPruned), "pruned/op")
			b.ReportMetric(float64(out.EstimatedScanBytes), "est-B/op")
		})
	}
}
