package readcapacity

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// A no-op INSERT is the first step of normal record admission. It must neither
// invalidate count-source epochs nor acquire the tenant epoch lock before the
// collection lock. This reproduces the lock inversion found by the HTTP screen.
func TestCollectionNoopAdmissionEpochLock(t *testing.T) {
	dsn := os.Getenv("CAPACITY_CONTROL_DSN")
	if dsn == "" {
		t.Skip("explicit local PostgreSQL fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ns := fmt.Sprintf("capacity_epoch_%d", time.Now().UnixNano())
	defer func() {
		for _, table := range []string{"field_value_work", "collections", "count_summary_source_epochs"} {
			_, _ = db.ExecContext(context.Background(), "DELETE FROM lake_admission."+table+" WHERE namespace=$1", ns)
		}
	}()
	insert := `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,'s','t','c') ON CONFLICT DO NOTHING`
	if _, err = db.ExecContext(ctx, insert, ns); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot) VALUES($1,'s','complete','source','1','derived','derived','1')`, ns); err != nil {
		t.Fatal(err)
	}
	epoch := func() int64 {
		var n int64
		if err := db.QueryRowContext(ctx, `SELECT revision FROM lake_admission.count_summary_source_epochs WHERE namespace=$1 AND tenant='t'`, ns).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := epoch()
	if _, err = db.ExecContext(ctx, insert, ns); err != nil {
		t.Fatal(err)
	}
	if after := epoch(); after != before {
		t.Fatalf("no-op admission advanced source epoch: %d -> %d", before, after)
	}
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if _, err = holder.ExecContext(ctx, `SELECT revision FROM lake_admission.count_summary_source_epochs WHERE namespace=$1 AND tenant='t' FOR UPDATE`, ns); err != nil {
		t.Fatal(err)
	}
	admission, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer admission.Rollback()
	if _, err = admission.ExecContext(ctx, `SET LOCAL lock_timeout='250ms'`); err != nil {
		t.Fatal(err)
	}
	if _, err = admission.ExecContext(ctx, insert, ns); err != nil {
		t.Fatal("no-op admission waits on publisher epoch lock", err)
	}
	if _, err = admission.ExecContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope='s' FOR UPDATE`, ns); err != nil {
		t.Fatal(err)
	}
	if err = admission.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot='2' WHERE namespace=$1`, ns); err != nil {
		t.Fatal(err)
	}
	if epoch() != before+1 {
		t.Fatal("real source change failed to invalidate epoch")
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.collections SET collection='renamed' WHERE namespace=$1`, ns); err != nil {
		t.Fatal(err)
	}
	if epoch() != before+2 {
		t.Fatal("real collection identity change failed to invalidate epoch")
	}
}
