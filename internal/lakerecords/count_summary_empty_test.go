package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func TestCountSummaryExplicitEmptyCoverage(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(map[bool]string{false: "all-empty", true: "mixed"}[mixed], func(t *testing.T) {
			root := t.TempDir()
			empty := countSummaryCoverage("empty", 0)
			sources := []fieldvalue.CountSummarySource{{Coverage: empty, Occurrences: fieldvalue.SourceCut{TableUUID: "occ", Snapshot: "21"}}}
			var rows []fieldvalue.Occurrence
			if mixed {
				full := countSummaryCoverage("populated", 1)
				sources = append(sources, fieldvalue.CountSummarySource{Coverage: full, Occurrences: sources[0].Occurrences})
				rows = append(rows, countSummaryOccurrence(full, "owner", "one", 1, false))
			}
			input := filepath.Join(root, "input.parquet")
			if mixed {
				writeCountSummaryOccurrences(t, input, rows)
			} else {
				seed := filepath.Join(root, "seed.parquet")
				writeCountSummaryOccurrences(t, seed, []fieldvalue.Occurrence{countSummaryOccurrence(empty, "owner", "one", 1, false)})
				db, err := sql.Open("duckdb", "")
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.Exec(`COPY (SELECT * FROM read_parquet(?) WHERE false) TO '`+membershipSQLString(input)+`' (FORMAT PARQUET)`, seed)
				db.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			opts := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, TempDir: t.TempDir()}
			plan, err := BuildCountSummaryPlan(context.Background(), input, filepath.Join(root, "plan"), sources, opts)
			if err != nil {
				t.Fatal(err)
			}
			loaded, _, err := LoadCountSummaryPlan(context.Background(), filepath.Join(root, "plan"))
			if err != nil {
				t.Fatal(err)
			}
			want := int64(len(rows))
			v, f, err := loaded.RowCounts()
			if err != nil || v != want || f != want || loaded.SourceProof != plan.SourceProof || len(loaded.Sources) != len(sources) {
				t.Fatal(loaded, err)
			}
			// Absent populated or incomplete sources cannot be relabelled empty.
			for _, incomplete := range []bool{false, true} {
				bad := append([]fieldvalue.CountSummarySource(nil), sources...)
				if incomplete {
					bad[0].Coverage.Status = "missing"
				} else {
					bad[0].Coverage.ExpectedRecords = 1
					bad[0].Coverage.IndexedRecords = 1
				}
				if _, err = BuildCountSummaryPlan(context.Background(), input, filepath.Join(t.TempDir(), "bad"), bad, opts); err == nil {
					t.Fatal("accepted missing source")
				}
			}
			if mixed {
				bad := append([]fieldvalue.CountSummarySource(nil), sources...)
				bad[1].Coverage.ExpectedRecords = 0
				bad[1].Coverage.IndexedRecords = 0
				if _, err = BuildCountSummaryPlan(context.Background(), input, filepath.Join(t.TempDir(), "bad"), bad, opts); !errors.Is(err, ErrEvidence) {
					t.Fatal("accepted rows under zero-record coverage", err)
				}
			}
		})
	}
}
