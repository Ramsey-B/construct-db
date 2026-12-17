package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func assertNoSourceUnitStages(t *testing.T, db *sql.DB) {
	t.Helper()
	var count int
	if err := db.QueryRow("SELECT count(*) FROM duckdb_tables() WHERE temporary AND table_name LIKE 'lake_unit_deletes_%'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("source-unit stage leaked: %d %v", count, err)
	}
}

func unitLinkFixture(t *testing.T, count int) (TableSnapshot, schemaFile, []nativeInventoryRow) {
	t.Helper()
	snapshot := TableSnapshot{TableUUID: "unit-table", MetadataLocation: "s3://fixture/table/metadata/m.metadata.json"}
	file := schemaFile{Path: "s3://fixture/table/data/source.parquet", Records: 1024, Bytes: 8192, Partition: "{}", Sequence: 7}
	file.Unit = schemacatalog.SourceUnit{ID: hashString(file.Path), Version: nativeUnitSeed(snapshot, file), MaxRecords: file.Records, MaxBytes: file.Bytes}
	var links []nativeInventoryRow
	for i := 0; i < count; i++ {
		r, err := inventoryRow("link", fmt.Sprintf("%064x", i+1), file.Unit.ID, fmt.Sprintf("s3://fixture/table/data/delete-%d.parquet", i))
		if err != nil {
			t.Fatal(err)
		}
		links = append(links, r)
		file.Unit.Version = hashString(file.Unit.Version + string(r.Value))
	}
	return snapshot, file, links
}

func TestInventoryUnitDeletesPagesAndValidatesCompleteBinding(t *testing.T) {
	for _, count := range []int{0, 1, 127, 128, 129, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			snapshot, file, links := unitLinkFixture(t, count)
			reads, yielded := 0, 0
			walk := inventoryUnitDeletes(snapshot, file, func(_ context.Context, after string, limit int) ([]nativeInventoryRow, error) {
				reads++
				if limit != 128 {
					t.Fatalf("unbounded page %d", limit)
				}
				start := 0
				for start < len(links) && links[start].Key <= after {
					start++
				}
				return links[start:min(start+limit, len(links))], nil
			})
			if err := walk(context.Background(), func(paths []string) error {
				yielded += len(paths)
				if len(paths) > 128 {
					t.Fatal("unbounded yield")
				}
				return nil
			}); err != nil || yielded != count || reads != count/128+1 {
				t.Fatalf("yielded=%d reads=%d err=%v", yielded, reads, err)
			}
		})
	}
	for _, damage := range []string{"missing-tail", "wrong-source", "wrong-uuid", "wrong-parent", "reordered", "wrong-path", "duplicate", "over-budget"} {
		t.Run(damage, func(t *testing.T) {
			snapshot, file, links := unitLinkFixture(t, 129)
			switch damage {
			case "missing-tail":
				links = links[:128]
			case "wrong-source":
				file.Sequence++
			case "wrong-uuid":
				snapshot.TableUUID = "wrong"
			case "wrong-parent":
				links[128].Parent = "other"
			case "reordered":
				links[128].Key = links[0].Key
			case "wrong-path":
				links[128].Value, _ = json.Marshal("s3://other/table/data/d.parquet")
			case "duplicate":
				links[1] = links[0]
			}
			at := 0
			walk := inventoryUnitDeletes(snapshot, file, func(_ context.Context, _ string, limit int) ([]nativeInventoryRow, error) {
				if damage == "over-budget" {
					return links, nil
				}
				end := min(at+limit, len(links))
				page := links[at:end]
				at = end
				return page, nil
			})
			if err := walk(context.Background(), func([]string) error { return nil }); !errors.Is(err, ErrEvidence) {
				t.Fatalf("damaged link set accepted: %v", err)
			}
		})
	}
}

func TestSchemaRangeDeletePreservesDisjointUnit(t *testing.T) {
	ctx := context.Background()
	snapshot, file, _ := unitLinkFixture(t, 0)
	file.Records = schemaSourceRangeRows + 2
	first := file
	first.RangeEnd = schemaSourceRangeRows
	second := file
	second.RangeStart, second.RangeEnd = schemaSourceRangeRows, file.Records
	if !first.validSchemaRange() || !second.validSchemaRange() || first.unitID() >= second.unitID() {
		t.Fatal("invalid range order or bounds")
	}
	deletePath := "s3://fixture/table/data/delete.parquet"
	link, err := inventoryRow("link", hashString(deletePath), hashString(file.Path), schemaRangeDelete{Path: deletePath, Low: schemaSourceRangeRows, High: schemaSourceRangeRows})
	if err != nil {
		t.Fatal(err)
	}
	first.Unit = schemacatalog.SourceUnit{ID: first.unitID(), Version: nativeUnitSeed(snapshot, first)}
	second.Unit = schemacatalog.SourceUnit{ID: second.unitID(), Version: sourceUnitWithDelete(nativeUnitSeed(snapshot, second), deletePath)}
	read := func(context.Context, string, int) ([]nativeInventoryRow, error) {
		return []nativeInventoryRow{link}, nil
	}
	for _, f := range []schemaFile{first, second} {
		var paths []string
		if err := inventoryUnitDeletes(snapshot, f, read)(ctx, func(p []string) error {
			paths = append(paths, p...)
			return nil
		}); err != nil || (f.RangeStart == 0 && len(paths) != 0) || (f.RangeStart != 0 && (len(paths) != 1 || paths[0] != deletePath)) {
			t.Fatalf("range %d: applicable deletes %v, error %v", f.RangeStart, paths, err)
		}
	}
	// Read the second unit with an actual position delete. The first position
	// in this range is deleted; a preceding range must never enter its profile.
	db := stageTestDB(t)
	dir := t.TempDir()
	second.Path = filepath.Join(dir, "range-source.parquet")
	deleteFile := filepath.Join(dir, "range-delete.parquet")
	if _, err := db.Exec(`COPY (SELECT 't' tenant_id,'c' collection_id,i::VARCHAR record_id,1::BIGINT revision,false deleted,
 encode('{}') raw_bytes,sha256('{}') content_hash FROM range(?) as seq(i) ORDER BY i) TO `+bulkSQLLiteral(second.Path)+` (FORMAT PARQUET)`, file.Records); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`COPY (SELECT ?::VARCHAR file_path,?::BIGINT pos) TO `+bulkSQLLiteral(deleteFile)+` (FORMAT PARQUET)`, second.Path, second.RangeStart); err != nil {
		t.Fatal(err)
	}
	col := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	err = withSourceUnit(ctx, db, &second, inlineUnitDeletes([]string{deleteFile}), func(unit nativeSourceUnit) error {
		if n, err := unit.projectionRows(ctx, db, &second); err != nil || n != 1 {
			t.Fatalf("projection row count for clipped range = %d, %v", n, err)
		}
		page, err := schemaPhysicalSourcePage(ctx, db, &second, col, second.RangeStart, 2, unit.sql, unit.args)
		if err != nil || !page.Done || len(page.Records) != 1 || page.Records[0].ID != fmt.Sprint(file.Records-1) {
			t.Fatalf("range page = %+v err=%v", page, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSourceUnitDeleteFanoutAndTypedPreparation(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	if _, err := db.Exec("SET memory_limit='256MiB'; SET threads=2"); err != nil {
		t.Fatal(err)
	}
	p := subtreeLayout(t)
	_, _, input := typedArrayFixture(t, db, p, []string{
		`{"n":7,"a":[{"x":"yes"}]}`, `{"n":11,"a":[{"x":"no"}]}`,
		`{"n":13,"a":[{"x":"yes"}]}`, `{"n":17,"a":[{"x":"no"}]}`,
	}, 1, "c")
	dir := t.TempDir()
	file := schemaFile{Path: filepath.Join(dir, "source.parquet"), Records: 4}
	if _, err := db.Exec("COPY (SELECT * FROM " + input + " ORDER BY record_id) TO '" + sqlString(file.Path) + "' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	// A late delete removes row 2 beyond the previous 128-link boundary. All
	// intervening files target another source; those positions must not apply.
	var paths []string
	for i := 0; i < 129; i++ {
		path := filepath.Join(dir, fmt.Sprintf("delete-%d.parquet", i))
		target, position := "s3://not-readable/unrelated.parquet", int64(999)
		if i == 0 || i == 128 {
			target, position = file.Path, int64(i/64)
		}
		if _, err := db.Exec("COPY (SELECT ?::VARCHAR file_path,?::BIGINT pos) TO '"+sqlString(path)+"' (FORMAT PARQUET)", target, position); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	walk := inlineUnitDeletes(paths)
	output := filepath.Join(dir, "typed-output.parquet")
	err := withSourceUnit(ctx, db, &file, walk, func(unit nativeSourceUnit) error {
		if strings.Contains(unit.sql, "iceberg_scan") || len(unit.args) != 1 || unit.args[0] != file.Path {
			t.Fatalf("whole-snapshot source escaped: %s %v", unit.sql, unit.args)
		}
		expected, err := unit.projectionRows(ctx, db, &file)
		if err != nil || expected != 2 {
			t.Fatal("exact surviving population", expected, err)
		}
		page, err := schemaPhysicalSourcePage(ctx, db, &file, jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, 0, 1, unit.sql, unit.args)
		if err != nil || page.Done || page.Cursor != "row:2" || len(page.Records) != 1 || page.Records[0].ID != "1" {
			t.Fatalf("first physical page %+v err=%v", page, err)
		}
		page, err = schemaPhysicalSourcePage(ctx, db, &file, jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, 2, 1, unit.sql, unit.args)
		if err != nil || !page.Done || page.Cursor != "row:4" || len(page.Records) != 1 || page.Records[0].ID != "3" {
			t.Fatalf("second physical page %+v err=%v", page, err)
		}
		rows, err := writeTypedArtifact(ctx, db, unit.sql, unit.args, output, []scalarProjection{p}, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Rows: &expected})
		if err != nil || rows != 2 {
			t.Fatalf("typed unit rows=%d err=%v", rows, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	rows, err := db.Query("SELECT record_id FROM read_parquet(?) ORDER BY record_id", output)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || !slices.Equal(ids, []string{"1", "3"}) {
		t.Fatalf("typed unit resurrected deleted rows: %v %v", ids, err)
	}
	q := querySQL{}
	var sum, mismatches int64
	proof := q.typedProjectionProof(p)
	statement := "SELECT sum(p_0001_t.f1_v),count(*) FILTER(WHERE p_0001_h IS DISTINCT FROM " + proof + ") FROM read_parquet(" + q.param(output) + ")"
	if err := db.QueryRow(statement, q.args...).Scan(&sum, &mismatches); err != nil || sum != 28 || mismatches != 0 {
		t.Fatalf("typed values/proofs changed: sum=%d mismatches=%d err=%v", sum, mismatches, err)
	}
	assertNoSourceUnitStages(t, db)
	// A failure after the first page must not expose even a partial source.
	for _, failure := range []string{"missing-file", "late-binding", "cancel", "consumer"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			called := false
			walk := func(ctx context.Context, yield func([]string) error) error {
				if err := yield(paths[:128]); err != nil {
					return err
				}
				switch failure {
				case "missing-file":
					return yield([]string{filepath.Join(dir, "missing.parquet")})
				case "late-binding":
					return ErrEvidence
				case "cancel":
					cancel()
				}
				return nil
			}
			err := withSourceUnit(ctx, db, &file, walk, func(nativeSourceUnit) error { called = true; return ErrEvidence })
			if err == nil || called != (failure == "consumer") {
				t.Fatalf("partial/cancelled source escaped: called=%v err=%v", called, err)
			}
			assertNoSourceUnitStages(t, db)
		})
	}
}

func TestSourceUnitRejectsInvalidPositionsAndPreservesDuplicates(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	dir := t.TempDir()
	file := schemaFile{Path: filepath.Join(dir, "source.parquet"), Records: 3}
	if _, err := db.Exec("COPY (SELECT range record_id FROM range(3)) TO '" + sqlString(file.Path) + "' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	for _, declared := range []int64{0, 2, 4} {
		bad := file
		bad.Records = declared
		if _, err := (nativeSourceUnit{}).projectionRows(ctx, db, &bad); !errors.Is(err, ErrEvidence) {
			t.Fatal("physical inventory mismatch accepted", declared, err)
		}
	}
	if n, err := (nativeSourceUnit{}).projectionRows(ctx, db, &file); err != nil || n != 3 {
		t.Fatal("undeleted population", n, err)
	}
	allDeletes := filepath.Join(dir, "all-deletes.parquet")
	if _, err := db.Exec("COPY (SELECT ?::VARCHAR file_path,range::BIGINT pos FROM range(3)) TO '"+sqlString(allDeletes)+"' (FORMAT PARQUET)", file.Path); err != nil {
		t.Fatal(err)
	}
	if err := withSourceUnit(ctx, db, &file, inlineUnitDeletes([]string{allDeletes}), func(unit nativeSourceUnit) error {
		n, err := unit.projectionRows(ctx, db, &file)
		if err != nil || n != 0 {
			t.Fatal("fully deleted population", n, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"NULL", "-1", "3", "9223372036854775807", "1"} {
		t.Run(value, func(t *testing.T) {
			deletePath := filepath.Join(dir, "delete-"+value+".parquet")
			if _, err := db.Exec("COPY (SELECT ?::VARCHAR file_path,"+value+"::BIGINT pos FROM range(3)) TO '"+sqlString(deletePath)+"' (FORMAT PARQUET)", file.Path); err != nil {
				t.Fatal(err)
			}
			called := false
			err := withSourceUnit(ctx, db, &file, inlineUnitDeletes([]string{deletePath, deletePath}), func(unit nativeSourceUnit) error {
				called = true
				if n, err := unit.projectionRows(ctx, db, &file); err != nil || n != 2 {
					t.Fatal("repeated delete population", n, err)
				}
				var count, sum int64
				if err := db.QueryRow("SELECT count(*),sum(record_id) FROM "+unit.sql, unit.args...).Scan(&count, &sum); err != nil || count != 2 || sum != 2 {
					t.Fatalf("duplicate deletes changed multiplicity: count=%d sum=%d err=%v", count, sum, err)
				}
				return nil
			})
			if value == "1" {
				if err != nil || !called {
					t.Fatal("valid repeated delete rejected", err)
				}
			} else if err == nil || called {
				t.Fatal("invalid position exposed a source", err)
			}
			assertNoSourceUnitStages(t, db)
		})
	}
}
