package lakecontract

import (
	"context"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

func TestLakeAdmissionInitWithActiveSchemaWriter(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL fixture")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "LOCK TABLE lake_admission.schema_work IN ROW EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	if err = a.Init(ctx); err != nil {
		t.Fatalf("already-provisioned startup blocked active schema writer: %v", err)
	}
	other, err := lakerecords.NewAdmission(db, store, warehouse+"_new")
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Init(ctx); err != nil {
		t.Fatal("new namespace with provisioned schema", err)
	}
	var policies int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM lake_admission.policy WHERE namespace=$1", warehouse+"_new").Scan(&policies); err != nil || policies != 1 {
		t.Fatal("fast path skipped namespace policy", policies, err)
	}
	t.Log("already-provisioned startup succeeds while schema writer retains its table lock")
}
