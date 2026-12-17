package lakecontract

import (
	"context"
	"os"
	"testing"
)

// Attached-catalog reads should resolve the latest REST state rather than use
// DuckDB's transaction-time metadata-log reconstruction. Query-cut consistency
// is tested separately and uses explicit metadata locations and snapshot IDs.
func TestLakeIcebergCatalogResolutionSetting(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	db, err := recordOpener(bootstrapLake(t))(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var enabled bool
	if err = db.QueryRow(`SELECT current_setting('iceberg_use_metadata_log')::BOOLEAN`).Scan(&enabled); err != nil {
		t.Fatal(err)
	}
	if enabled {
		t.Fatal("attached Iceberg catalog metadata-log reconstruction remains enabled")
	}
}
