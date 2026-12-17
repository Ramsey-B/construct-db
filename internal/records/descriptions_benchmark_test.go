package records

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

// Build resolver-only synthetic fixtures efficiently. Cloning heads/profiles
// bypasses ingestion/catalog updates on purpose: this is NOT an ingest or
// end-to-end planner benchmark. Never point this helper at an application DB.
func descriptionScaleFixture(tb testing.TB, n int) *Store {
	tb.Helper()
	s, err := Open(filepath.Join(tb.TempDir(), "resolver.duckdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { s.Close() })
	ctx := context.Background()
	if _, err = s.Write(ctx, "bench", []Input{{RecordID: "seed", Data: json.RawMessage(`{"value":1}`), Metadata: json.RawMessage(`{"collection":"items"}`)}}, false, ""); err != nil {
		tb.Fatal(err)
	}
	if _, err = s.PutDescription(ctx, "value", DescriptionWrite{CatalogMutation: metadataMutation("bench", 0), Description: DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "value"}}}, Text: "Measured value"}}); err != nil {
		tb.Fatal(err)
	}
	for _, table := range []string{"heads", "record_profiles"} {
		// Table names are fixed test constants; every value is parameterized.
		if _, err = s.db.ExecContext(ctx, "INSERT INTO "+table+" SELECT h.* REPLACE ('copy-' || CAST(r.i AS VARCHAR) AS record_id) FROM "+table+" h CROSS JOIN range(?) r(i) WHERE h.tenant_id='bench' AND h.record_id='seed'", n-1); err != nil {
			tb.Fatal(err)
		}
	}
	if _, err = s.db.Exec("UPDATE schema_cohorts SET record_count=? WHERE tenant_id='bench'", n); err != nil {
		tb.Fatal(err)
	}
	// The cloned records have exactly the seed's collection/cohort/field set.
	// Scale its maintained contributions too, outside the measured read path.
	var raw string
	if err = s.db.QueryRow("SELECT fields FROM description_summaries WHERE tenant_id='bench'").Scan(&raw); err != nil {
		tb.Fatal(err)
	}
	fields := map[string]int64{}
	if err = json.Unmarshal([]byte(raw), &fields); err != nil {
		tb.Fatal(err)
	}
	for id := range fields {
		fields[id] = int64(n)
	}
	body, _ := json.Marshal(fields)
	if _, err = s.db.Exec("UPDATE description_summaries SET record_count=?,fields=?,body_bytes=?+length(collection_json)+length(array_lengths),scan_bytes=scan_bytes*? WHERE tenant_id='bench'", n, string(body), len(body), n); err != nil {
		tb.Fatal(err)
	}
	return s
}

func TestDescriptionResolutionRowBoundary(t *testing.T) {
	for _, n := range []int{maxResolutionRows, maxResolutionRows + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			s := descriptionScaleFixture(t, n)
			// Exercise the retained fallback limit, not the accelerated path.
			if _, err := s.db.Exec("UPDATE description_summary_state SET overflow=true WHERE tenant_id='bench'"); err != nil {
				t.Fatal(err)
			}
			out, err := s.ResolveDescriptions(context.Background(), DescriptionResolveRequest{TenantID: "bench"})
			if n == maxResolutionRows {
				if err != nil || out.RecordCount != int64(n) || len(out.Descriptions) != 1 || out.Descriptions[0].FieldRecords != int64(n) {
					t.Fatal(out, err)
				}
			} else {
				var e *Error
				if !errors.As(err, &e) || e.Code != "budget_exceeded" {
					t.Fatal("oversize scope must not return a partial resolution", err)
				}
			}
		})
	}
}

func BenchmarkDescriptionResolution(b *testing.B) {
	for _, n := range []int{100, 1000, 10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := descriptionScaleFixture(b, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := s.ResolveDescriptions(context.Background(), DescriptionResolveRequest{TenantID: "bench"})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Both modes retain the normal record/catalog write path. Overflow mode skips
// maintaining summary cells, but still pays the summary-state/profile checks;
// it is a cost comparison, not a historical no-summary baseline.
func BenchmarkDescriptionSummaryWrites(b *testing.B) {
	for _, overflow := range []bool{false, true} {
		name := "maintained"
		if overflow {
			name = "overflow_fallback"
		}
		b.Run(name, func(b *testing.B) {
			s, err := Open(filepath.Join(b.TempDir(), "writes.duckdb"))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { s.Close() })
			ctx := context.Background()
			if _, err = s.Write(ctx, "bench", []Input{{RecordID: "r", Data: json.RawMessage(`{"value":0,"items":[{"name":"x"}]}`)}}, false, ""); err != nil {
				b.Fatal(err)
			}
			if _, err = s.db.Exec("UPDATE description_summary_state SET overflow=? WHERE tenant_id='bench'", overflow); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				raw := json.RawMessage(fmt.Sprintf(`{"value":%d,"items":[{"name":"x"}]}`, i+1))
				if _, err = s.Write(ctx, "bench", []Input{{RecordID: "r", Data: raw}}, false, ""); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
