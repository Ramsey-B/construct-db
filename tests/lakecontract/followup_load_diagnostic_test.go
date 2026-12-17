package lakecontract

import (
	"context"
	"os"
	"testing"
)

// Read-only diagnosis of the retained first failed workload, not another trial.
func TestLakeFollowupLoadTombstones(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_FOLLOWUP_DIAGNOSTIC") != "1" {
		t.Skip("explicit retained-fixture diagnosis")
	}
	const warehouse = "preflight_1792097774504428256"
	ctx := context.Background()
	load := lakeQueryLoader(t, warehouse)
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for col, id := range map[string]string{"intune_devices": "a2", "okta_users": "p2"} {
		snap, err := load(ctx, ingestTable(col))
		if err != nil {
			t.Fatal(err)
		}
		var revision int64
		var deleted bool
		var size int
		err = db.QueryRowContext(ctx, `SELECT revision,deleted,octet_length(raw_bytes) FROM iceberg_scan(?,snapshot_from_id:=?) WHERE record_id=?`, snap.MetadataLocation, snap.SnapshotID, id).Scan(&revision, &deleted, &size)
		if err != nil || !deleted || revision != 2 || size != 0 {
			t.Fatal("unexpected native deletion representation", col, revision, deleted, size, err)
		}
		t.Logf("retained namespace=%s collection=%s record=%s revision=%d deleted=%t raw_bytes=%d", warehouse, col, id, revision, deleted, size)
	}
}
