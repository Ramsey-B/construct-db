package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Diagnostic only: pause publishers before invoking on a retained local fixture.
// DELETE is always rolled back, and both its effect and restoration are checked.
// Fresh engines compare identical predicates with external caching disabled.
func TestFieldValueMutationCost(t *testing.T) {
	tenant := os.Getenv("FIELDVALUE_MUTATION_PROBE_TENANT")
	tables := strings.Split(os.Getenv("FIELDVALUE_MUTATION_PROBE_TABLES"), ",")
	if tenant == "" {
		t.Skip("explicit retained mutation probe required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, table := range tables {
		if !identifier.MatchString(table) {
			t.Fatal("invalid table")
		}
		physical := "lake.fieldvalue." + table
		initial, err := completeQueryWriterOpen(ctx)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := initial.QueryContext(ctx, "SELECT DISTINCT record_id FROM "+physical+" WHERE tenant=? AND namespace='trino_application' AND collection='owners' ORDER BY record_id LIMIT 128", tenant)
		if err != nil {
			initial.Close()
			t.Fatal(err)
		}
		args := []any{tenant}
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			args = append(args, id)
		}
		err = rows.Err()
		rows.Close()
		initial.Close()
		if err != nil || len(args) < 2 {
			t.Fatal("no probe records", err)
		}
		predicate := "tenant=? AND namespace='trino_application' AND collection='owners' AND record_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(args)-1), ",") + ")"
		var expected int64
		for _, mode := range []string{"read", "delete_rollback"} {
			db, err := completeQueryWriterOpen(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, statement := range []string{"SET enable_external_file_cache=false", "SET httpfs_connection_caching=true", "CALL enable_logging('HTTP')", "CALL truncate_duckdb_logs()"} {
				if _, err = db.ExecContext(ctx, statement); err != nil {
					db.Close()
					t.Fatal(err)
				}
			}
			started := time.Now()
			var tx *sql.Tx
			if mode == "read" {
				err = db.QueryRowContext(ctx, "SELECT count(*) FROM "+physical+" WHERE "+predicate, args...).Scan(&expected)
			} else {
				tx, err = db.BeginTx(ctx, nil)
				if err == nil {
					_, err = tx.ExecContext(ctx, "DELETE FROM "+physical+" WHERE "+predicate, args...)
				}
			}
			elapsed := time.Since(started)
			if err != nil {
				if tx != nil {
					tx.Rollback()
				}
				db.Close()
				t.Fatal(err)
			}
			var query interface {
				QueryRowContext(context.Context, string, ...any) *sql.Row
			} = db
			if tx != nil {
				query = tx
			}
			var gets, files int
			err = query.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT CASE WHEN contains(request.url::VARCHAR,'.parquet') THEN request.url::VARCHAR END)
FROM duckdb_logs_parsed('HTTP') WHERE upper(request.type::VARCHAR)='GET'`).Scan(&gets, &files)
			if err != nil {
				if tx != nil {
					tx.Rollback()
				}
				db.Close()
				t.Fatal(err)
			}
			if tx != nil {
				var remaining int64
				err = tx.QueryRowContext(ctx, "SELECT count(*) FROM "+physical+" WHERE "+predicate, args...).Scan(&remaining)
				rollbackErr := tx.Rollback()
				if err != nil || rollbackErr != nil || remaining != 0 {
					db.Close()
					t.Fatal("delete effect or rollback failed", remaining, err, rollbackErr)
				}
				if err = db.QueryRowContext(ctx, "SELECT count(*) FROM "+physical+" WHERE "+predicate, args...).Scan(&remaining); err != nil || remaining != expected {
					db.Close()
					t.Fatal("rollback changed records", remaining, expected, err)
				}
			}
			db.Close()
			t.Logf("table_kind=%s mode=%s records=%d matched_rows=%d elapsed=%s get_requests=%d parquet_objects=%d", map[bool]string{true: "posting", false: "occurrence"}[strings.HasSuffix(table, "_p")], mode, len(args)-1, expected, elapsed, gets, files)
			if expected <= 0 {
				t.Fatal(fmt.Sprintf("empty %s proof", mode))
			}
		}
	}
}
