package lakecontract

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Opt-in retained-state diagnosis, never a capacity acceptance substitute.
// Only absent identities are deleted, inside a rolled-back transaction. Run
// after a capacity arm, not concurrently with its accounting window.
func TestFieldValueMutationPruningDiagnostic(t *testing.T) {
	if os.Getenv("FIELDVALUE_MUTATION_PRUNING_DIAGNOSTIC") != "1" {
		t.Skip("explicit retained-table delete-versus-select pruning diagnosis")
	}
	warehouse, table, tenant, collection := os.Getenv("DIAG_WAREHOUSE"), os.Getenv("DIAG_TABLE"), os.Getenv("DIAG_TENANT"), os.Getenv("DIAG_COLLECTION")
	if warehouse == "" || tenant == "" || collection == "" || !regexp.MustCompile(`^[a-z][a-z0-9_]+$`).MatchString(table) {
		t.Fatal("explicit diagnostic scope required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db := fieldValueDB(t, ctx, warehouse)
	lakeExec(t, db, "SET http_keep_alive=true")
	predicate := "tenant=? AND namespace=? AND collection=? AND record_id IN (" + strings.TrimSuffix(strings.Repeat("?,", 128), ",") + ")"
	args := []any{tenant, warehouse, collection}
	for i := 0; i < 128; i++ {
		args = append(args, fmt.Sprintf("__absent_pruning_diagnostic_%d_%d", time.Now().UnixNano(), i))
	}
	physical := "lake.fieldvalue." + table
	before := fieldValueTableMetadata(t, warehouse, "fieldvalue", table)
	for _, statement := range []string{"SELECT record_id FROM " + physical + " WHERE " + predicate, "DELETE FROM " + physical + " WHERE " + predicate} {
		var kind, plan string
		if err := db.QueryRowContext(ctx, "EXPLAIN (FORMAT JSON) "+statement, args...).Scan(&kind, &plan); err != nil {
			t.Fatal(err)
		}
		t.Logf("PRUNING_PLAN statement=%s plan=%s", strings.Fields(statement)[0], plan)
	}
	fieldValueResetHTTPStats(t, db)
	started := time.Now()
	var found int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+physical+" WHERE "+predicate, args...).Scan(&found); err != nil || found != 0 {
		t.Fatal("diagnostic identity is not absent", found, err)
	}
	t.Logf("PRUNING_READ elapsed=%s http=%+v", time.Since(started), fieldValueReadHTTPStats(t, db))
	fieldValueResetHTTPStats(t, db)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	started = time.Now()
	result, err := tx.ExecContext(ctx, "DELETE FROM "+physical+" WHERE "+predicate, args...)
	if err != nil {
		t.Fatal(err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 0 {
		t.Fatal("absent delete changed rows", affected, err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	t.Logf("PRUNING_DELETE elapsed=%s http=%+v", time.Since(started), fieldValueReadHTTPStats(t, db))
	after := fieldValueTableMetadata(t, warehouse, "fieldvalue", table)
	if before.Location != after.Location || before.Metadata.Snapshot != after.Metadata.Snapshot {
		t.Fatal("table changed during isolated diagnostic")
	}
}
