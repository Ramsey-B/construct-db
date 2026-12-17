package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionArtifactWriterValidation(t *testing.T) {
	for _, typed := range []bool{false, true} {
		t.Run(fmt.Sprintf("typed=%t", typed), func(t *testing.T) {
			db := stageTestDB(t)
			ctx := context.Background()
			layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
			scalar := "p_0001"
			write := writeScalarArtifact
			if typed {
				layout[0].Alias = "p_0002"
				layout = append([]scalarProjection{subtreeLayout(t)}, layout...)
				scalar, write = "p_0002", writeTypedArtifact
			}
			// Legal missing/null/mismatch/uncovered/deleted states must not prevent
			// publication or be relabeled as complete coverage.
			docs := []string{`{"n":9007199254740993,"a":[{"x":"yes"}]}`, `{"n":null,"a":[]}`, `{}`, `{"n":"drift","a":[{"x":17}]}`, ""}
			_, _, source := projectionExecutionFixture(t, db, layout, docs, 1, "c")
			// All rows can be individually valid yet belong to the wrong source,
			// or a filter/backfill can silently lose a valid parent. Scope and exact
			// expected population must be checked before COPY creates any output.
			wantRows := int64(len(docs))
			bound := projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Rows: &wantRows}
			for _, damage := range []string{"missing", "unexpected-empty", "wrong-tenant", "wrong-collection", "count-too-small"} {
				t.Run("binding/"+damage, func(t *testing.T) {
					input, binding := source, bound
					switch damage {
					case "missing":
						input = "(SELECT * FROM " + source + " WHERE record_id<>'0')"
					case "unexpected-empty":
						input = "(SELECT * FROM " + source + " WHERE false)"
					case "wrong-tenant":
						binding.Collection.TenantID = "other"
					case "wrong-collection":
						binding.Collection.CollectionID = "other"
					case "count-too-small":
						smaller := wantRows - 1
						binding.Rows = &smaller
					}
					path := filepath.Join(t.TempDir(), "rejected.parquet")
					if _, err := write(ctx, db, input, nil, path, layout, binding); !errors.Is(err, ErrEvidence) {
						t.Fatal("unbound/incomplete source accepted", err)
					}
					if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("rejected source emitted output", err)
					}
				})
			}
			if n, err := write(ctx, db, source, nil, filepath.Join(t.TempDir(), "bound.parquet"), layout, bound); err != nil || n != wantRows {
				t.Fatal("bound source rejected", n, err)
			}
			zero := int64(0)
			emptyBinding := bound
			emptyBinding.Rows = &zero
			if n, err := write(ctx, db, "(SELECT * FROM "+source+" WHERE false)", nil, filepath.Join(t.TempDir(), "bound-empty.parquet"), layout, emptyBinding); err != nil || n != 0 {
				t.Fatal("verified empty source rejected", n, err)
			}
			mutations := map[string]string{
				"empty tenant":          "UPDATE damaged_source SET tenant_id=''",
				"null collection":       "UPDATE damaged_source SET collection_id=NULL",
				"empty id":              "UPDATE damaged_source SET record_id='' WHERE record_id='0'",
				"bad revision":          "UPDATE damaged_source SET revision=0 WHERE record_id='0'",
				"missing operation":     "UPDATE damaged_source SET operation_id=NULL WHERE record_id='0'",
				"missing deleted":       "UPDATE damaged_source SET deleted=NULL WHERE record_id='0'",
				"bad digest":            "UPDATE damaged_source SET content_hash='bad' WHERE record_id='0'",
				"wrong contract":        "UPDATE damaged_source SET projection_complete=true",
				"duplicate parent":      "INSERT INTO damaged_source SELECT * FROM damaged_source WHERE record_id='0'",
				"changed scalar":        "UPDATE damaged_source SET " + scalar + "=17 WHERE record_id='0'",
				"missing scalar proof":  "UPDATE damaged_source SET " + scalar + "_h=NULL WHERE record_id='0'",
				"value without state":   "UPDATE damaged_source SET " + scalar + "_s=NULL WHERE record_id='0'",
				"missing present value": "UPDATE damaged_source SET " + scalar + "=NULL WHERE record_id='0'",
				"unknown state":         "UPDATE damaged_source SET " + scalar + "_s=5 WHERE record_id='0'",
				"deleted values":        "UPDATE damaged_source SET deleted=true WHERE record_id='0'",
			}
			if typed {
				mutations["changed compact"] = `UPDATE damaged_source SET p_0001='{}' WHERE record_id='0'`
				mutations["missing compact proof"] = `UPDATE damaged_source SET p_0001_h=NULL WHERE record_id='0'`
			}
			for name, mutation := range mutations {
				t.Run(name, func(t *testing.T) {
					if _, err := db.Exec("CREATE OR REPLACE TEMP TABLE damaged_source AS SELECT * FROM " + source + "; " + mutation); err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(t.TempDir(), "rejected.parquet")
					if _, err := write(ctx, db, "damaged_source", nil, path, layout); !errors.Is(err, ErrEvidence) {
						t.Fatalf("invalid publication accepted: %v", err)
					}
					if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("writer emitted invalid output: %v", err)
					}
				})
			}
			// Valid proofs do not justify mixing scopes in a source-unit file.
			if _, err := db.Exec("CREATE OR REPLACE TEMP TABLE damaged_source AS SELECT * FROM " + source + "; UPDATE damaged_source SET collection_id='other' WHERE record_id='0'"); err != nil {
				t.Fatal(err)
			}
			for _, p := range layout {
				q := querySQL{}
				if _, err := db.Exec("UPDATE damaged_source SET "+p.Alias+"_h="+q.projectionProof(p, "")+" WHERE record_id='0'", q.args...); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := write(ctx, db, "damaged_source", nil, filepath.Join(t.TempDir(), "scope.parquet"), layout); !errors.Is(err, ErrEvidence) {
				t.Fatal("mixed scopes accepted", err)
			}
			// Successful, empty, cancelled and failed writes all release stages.
			for _, empty := range []bool{false, true} {
				path := filepath.Join(t.TempDir(), "valid.parquet")
				where, want := "", int64(len(docs))
				if empty {
					where, want = " WHERE false", 0
				}
				n, err := write(ctx, db, "(SELECT * FROM "+source+where+" ORDER BY record_id DESC)", nil, path, layout)
				if err != nil || n != want {
					t.Fatal("valid output rejected", n, want, err)
				}
				n, err = verifyProjectionOrderWithEmpty(ctx, path, []string{"record_id"}, true)
				if err != nil || n != want {
					t.Fatal("physical output not sorted", n, want, err)
				}
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := write(cancelled, db, source, nil, filepath.Join(t.TempDir(), "cancelled.parquet"), layout); !errors.Is(err, context.Canceled) {
				t.Fatal("cancelled write continued", err)
			}
			var stages int
			if err := db.QueryRow(`SELECT count(*) FROM duckdb_tables() WHERE temporary AND starts_with(table_name,'lake_projection_artifact_stage_')`).Scan(&stages); err != nil || stages != 0 {
				t.Fatal("writer stage leak", stages, err)
			}
		})
	}
}

// Check the physical artifact, not an ORDER BY on a later read. A point-ID
// predicate must have disjoint row-group ranges available to the engine. This
// proves useful local file statistics, not native manifest/file pruning or a
// bypass of the existing whole-population query guards.
func TestProjectionArtifactRecordIDRanges(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	_, _, source := projectionExecutionFixture(t, db, layout, []string{`{"n":7}`}, 1, "c")
	const population = 270000
	// Generate only artifact columns and descending IDs directly. Expanding the
	// fixture's raw/profile blobs into another sorted temp table would measure
	// an unrelated corpus-sized test generator, not the production writer.
	q := querySQL{}
	columns := queryspec.ScalarArtifactColumns(layout)
	for i, name := range columns {
		if name == "record_id" {
			columns[i] = "lpad(CAST(" + fmt.Sprint(population) + "-i AS VARCHAR),9,'0') AS record_id"
		}
	}
	expanded := "SELECT " + strings.Join(columns, ",") + " FROM " + source + " CROSS JOIN range(" + fmt.Sprint(population) + ") r(i)"
	input := "(WITH expanded AS (" + expanded + ") SELECT * REPLACE (" + q.projectionProof(layout[0], "") + " AS p_0001_h) FROM expanded)"
	path := filepath.Join(t.TempDir(), "ranges.parquet")
	if n, err := writeScalarArtifact(ctx, db, input, q.args, path, layout); err != nil || n != population {
		t.Fatal("write sorted ranges", n, err)
	}
	rows, err := db.Query(`SELECT row_group_num_rows,stats_min_value,stats_max_value FROM parquet_metadata(?) WHERE path_in_schema='record_id' ORDER BY row_group_id`, path)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var total, candidateRows int64
	groups, candidateGroups, previous := 0, 0, ""
	for rows.Next() {
		var n int64
		var low, high string
		if err := rows.Scan(&n, &low, &high); err != nil {
			t.Fatal(err)
		}
		if low > high || (groups > 0 && previous >= low) {
			t.Fatal("overlapping/unordered record-ID ranges", previous, low, high)
		}
		if low <= "000000001" && high >= "000000001" {
			candidateGroups++
			candidateRows += n
		}
		groups++
		total += n
		previous = high
	}
	if err := rows.Err(); err != nil || total != population || groups < 2 || candidateGroups != 1 || candidateRows >= population/2 {
		t.Fatal("point ID cannot prune row-group ranges", total, groups, candidateGroups, candidateRows, err)
	}
}

// The row-group target is shared by both writers. COPY can flush a whole vector
// beyond the target; measure actual bounded groups, not an exact flush boundary.
func TestProjectionArtifactSmallFileGrouping(t *testing.T) {
	for _, typed := range []bool{false, true} {
		t.Run(fmt.Sprint("typed=", typed), func(t *testing.T) {
			db := stageTestDB(t)
			layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
			write := writeScalarArtifact
			if typed {
				layout = []scalarProjection{subtreeLayout(t)}
				write = writeTypedArtifact
			}
			_, _, source := projectionExecutionFixture(t, db, layout, []string{`{"n":7,"a":[{"x":"yes"}]}`}, 1, "c")
			columns := queryspec.ProjectionIdentityColumns()
			for _, p := range layout {
				columns = append(columns, p.Alias, p.Alias+"_s", p.Alias+"_h")
			}
			for i, name := range columns {
				if name == "record_id" {
					columns[i] = "lpad(i::VARCHAR,9,'0') record_id"
				}
			}
			q := querySQL{}
			const population = 20000
			expanded := "SELECT " + strings.Join(columns, ",") + " FROM " + source + " CROSS JOIN range(" + fmt.Sprint(population) + ") r(i)"
			input := "(WITH expanded AS (" + expanded + ") SELECT * REPLACE (" + q.projectionProof(layout[0], "") + " AS " + layout[0].Alias + "_h) FROM expanded)"
			file := filepath.Join(t.TempDir(), "bounded.parquet")
			if n, err := write(context.Background(), db, input, q.args, file, layout); err != nil || n != population {
				t.Fatal(n, err)
			}
			var groups, largest, rows int
			if err := db.QueryRow(`SELECT count(*),max(row_group_num_rows),sum(row_group_num_rows) FROM parquet_metadata(?) WHERE path_in_schema='record_id'`, file).Scan(&groups, &largest, &rows); err != nil || groups < 2 || largest > 10240 || rows != population {
				t.Fatal("shared bounded grouping", groups, largest, rows, err)
			}
		})
	}
}
