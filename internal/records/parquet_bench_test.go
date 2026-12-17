package records

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
)

// A small reproducible baseline, not a large-scale or physical-I/O benchmark.
func BenchmarkQueryReadRoutes(b *testing.B) {
	s, err := Open(filepath.Join(b.TempDir(), "catalog.duckdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	for i := 0; i < 128; i++ {
		role := "User"
		if i%4 == 0 {
			role = "Admin"
		}
		data := fmt.Sprintf(`{"groups":[{"name":"Finance","role":%q},{"name":"Other","role":"Admin"}]}`, role)
		if _, err = s.Write(ctx, "bench", []Input{{RecordID: fmt.Sprint(i), Data: json.RawMessage(data)}}, false, ""); err != nil {
			b.Fatal(err)
		}
	}
	cfg := ExportConfig{Destination: filepath.Join(b.TempDir(), "batches"), MaxRows: 16, MaxBytes: 64 * 1024 * 1024}
	for {
		out, err := s.Flush(ctx, cfg)
		if err != nil {
			b.Fatal(err)
		}
		if out == nil {
			break
		}
	}
	cat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "bench", Query: "role"})
	if err != nil {
		b.Fatal(err)
	}
	ids := map[string]string{}
	for _, f := range cat.Fields {
		ids[f.Path] = f.FieldID
	}
	p := Plan{PlanVersion: 1, TenantID: "bench", Aggregate: &Aggregate{Op: "record_count"}, Where: &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: ids[`$["groups"]`], Where: &Predicate{And: []*Predicate{{FieldID: ids[`$["groups"][*]["name"]`], Op: "eq", Value: json.RawMessage(`"Finance"`)}, {FieldID: ids[`$["groups"][*]["role"]`], Op: "eq", Value: json.RawMessage(`"Admin"`)}}}}}}
	for _, mode := range []string{"heads", "parquet"} {
		b.Run(mode, func(b *testing.B) {
			if err := s.SetQueryReadMode(mode); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			var out QueryResult
			for i := 0; i < b.N; i++ {
				out, err = s.ExecuteQuery(ctx, p)
				if err != nil {
					b.Fatal(err)
				}
				if out.Count == nil || *out.Count != 32 {
					b.Fatalf("incorrect count: %+v", out)
				}
			}
			b.ReportMetric(float64(out.ParquetFiles), "files/op")
			b.ReportMetric(float64(out.EstimatedScanBytes), "est-B/op")
		})
	}
}
