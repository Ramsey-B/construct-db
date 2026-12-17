package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Explicit retained-local fixture only; publishers and cleanup must be paused.
// Production selection, exact verification, CAS and publication run unchanged.
func TestOccurrenceCompactionBucket(t *testing.T) {
	name := os.Getenv("FIELDVALUE_OCCURRENCE_COMPACT_TABLE")
	if name == "" {
		t.Skip("explicit retained occurrence fixture required")
	}
	if !identifier.MatchString(name) || strings.HasSuffix(name, "_p") {
		t.Fatal("invalid occurrence table")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	control, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	a := &Admission{control: control, store: &Store{}, namespace: "trino_application"}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	load, err := indexCostLoader(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	original, err := load(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	db, err := completeQueryWriterOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	beforePath := filepath.Join(t.TempDir(), "before.parquet")
	if _, err = db.ExecContext(ctx, "COPY (SELECT * FROM iceberg_scan(?,snapshot_from_id:=?)) TO '"+strings.ReplaceAll(beforePath, "'", "''")+"' (FORMAT PARQUET)", original.MetadataLocation, original.SnapshotID); err != nil {
		t.Fatal(err)
	}
	db.Close()
	cfg := completeQueryMaintenanceConfig("fieldvalue")
	cfg.Observe = func(_ MaintenanceJob, b []byte, err error) {
		t.Logf("occurrence_compaction success=%t report=%s", err == nil, b)
		if !json.Valid(b) {
			t.Error("missing accounting")
		}
	}
	maintenance, err := NewMaintenanceCommand(cfg, load)
	if err != nil {
		t.Fatal(err)
	}
	defer maintenance.Close()
	check := func(snapshot TableSnapshot) {
		t.Helper()
		db, err := completeQueryWriterOpen(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var same bool
		err = db.QueryRowContext(ctx, `WITH before_rows AS (SELECT * FROM read_parquet(?)), after_rows AS (SELECT * FROM iceberg_scan(?,snapshot_from_id:=?)) SELECT NOT EXISTS((SELECT * FROM before_rows EXCEPT ALL SELECT * FROM after_rows) UNION ALL (SELECT * FROM after_rows EXCEPT ALL SELECT * FROM before_rows))`, beforePath, snapshot.MetadataLocation, snapshot.SnapshotID).Scan(&same)
		if err != nil || !same {
			t.Fatal("full stored occurrence multiset changed", snapshot.SnapshotID, same, err)
		}
	}
	drained := false
	for turn := 0; turn < 12; turn++ {
		started := time.Now()
		out, err := a.CompactFieldValueTable(ctx, name, load, maintenance, false)
		if err != nil || !out.Active {
			t.Fatal("automatic occurrence turn", out, err)
		}
		t.Logf("occurrence_turn=%d elapsed=%s result=%+v", turn, time.Since(started), out)
		current, err := load(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		check(current)
		if out.Outcome.Noop {
			drained = true
			break
		}
	}
	if !drained {
		t.Fatal("bounded occurrence turns did not settle")
	}
	check(original)
	t.Log("exact current and retained old occurrence snapshots passed")
}
