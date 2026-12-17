package records

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// The exact numeric companion has one entry per array ordinal, including null
// placeholders. Two numeric comparisons plus a string test must match one element.
func numericArrayFixture(size int) string {
	var b strings.Builder
	b.WriteString(`{"items":[`)
	for i := 0; i < size; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		switch i % 4 {
		case 0:
			b.WriteString(`{"n":0.123456789123456782,"m":9007199254740993,"tag":"yes"}`)
		case 1:
			b.WriteString(`{"n":0.123456789123456781,"m":9007199254740993,"tag":"yes"}`)
		case 2:
			b.WriteString(`{"n":0.123456789123456782,"m":9007199254740992,"tag":"yes"}`)
		case 3:
			b.WriteString(`{"n":null,"m":"9007199254740993","tag":"no"}`)
		}
	}
	b.WriteString(`]}`)
	return b.String()
}

func numericArrayPlan(fields []Field) Plan {
	ids := map[string]string{}
	for _, f := range fields {
		ids[f.Path] = f.FieldID
	}
	return Plan{PlanVersion: 1, TenantID: "bench", Aggregate: &Aggregate{
		Op: "element_count", ArrayFieldID: ids[`$["items"]`], Where: &Predicate{And: []*Predicate{
			{FieldID: ids[`$["items"][*]["n"]`], Op: "gte", Value: json.RawMessage(`0.123456789123456782`)},
			{FieldID: ids[`$["items"][*]["m"]`], Op: "eq", Value: json.RawMessage(`9007199254740993`)},
			{FieldID: ids[`$["items"][*]["tag"]`], Op: "eq", Value: json.RawMessage(`"yes"`)},
		}},
	}}
}

func BenchmarkNumericArrayExecution(b *testing.B) {
	for _, size := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			s, err := Open(filepath.Join(b.TempDir(), "catalog.duckdb"))
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			ctx := context.Background()
			if _, err = s.Write(ctx, "bench", []Input{{RecordID: "r", Data: json.RawMessage(numericArrayFixture(size))}}, false, ""); err != nil {
				b.Fatal(err)
			}
			if _, err = s.Flush(ctx, ExportConfig{Destination: filepath.Join(b.TempDir(), "archive"), MaxRows: 100, MaxBytes: 8 * 1024 * 1024}); err != nil {
				b.Fatal(err)
			}
			cat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "bench", Limit: 200})
			if err != nil {
				b.Fatal(err)
			}
			p := numericArrayPlan(cat.Fields)
			for _, mode := range []string{"heads", "parquet"} {
				b.Run(mode, func(b *testing.B) {
					if err := s.SetQueryReadMode(mode); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						out, err := s.ExecuteQuery(ctx, p)
						if err != nil {
							b.Fatal(err)
						}
						if out.Count == nil || *out.Count != int64(size/4) {
							b.Fatalf("incorrect count: %+v", out)
						}
					}
					b.ReportMetric(float64(size), "elements/op")
				})
			}
		})
	}
}
