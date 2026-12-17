package records

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func maintenanceConfig(t *testing.T) MaintenanceConfig {
	t.Helper()
	return MaintenanceConfig{Destination: filepath.Join(t.TempDir(), "batches"), HistoryRetention: 24 * time.Hour, MinBatches: 2, MaxBatches: 32, MaxRows: 1000, MaxBytes: 64 * 1024 * 1024}
}
func archive(t *testing.T, s *Store, cfg MaintenanceConfig) *ExportResult {
	t.Helper()
	out, err := s.Flush(context.Background(), ExportConfig{Destination: cfg.Destination, MaxRows: 1000, MaxBytes: 64 * 1024 * 1024})
	if err != nil || out == nil {
		t.Fatalf("flush: %+v %v", out, err)
	}
	return out
}
func ageHistory(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.db.Exec("UPDATE revisions SET superseded_at=? WHERE superseded_at IS NOT NULL", time.Now().UTC().Add(-48*time.Hour).Format(time.RFC3339Nano))
	if err != nil {
		t.Fatal(err)
	}
}
func revisionCount(t *testing.T, s *Store, want int64) {
	t.Helper()
	var count int64
	if err := s.db.QueryRow("SELECT count(*) FROM revisions").Scan(&count); err != nil || count != want {
		t.Fatalf("revision count %d want %d: %v", count, want, err)
	}
}

func TestMaintenanceCompactsAndExpiresSafely(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"n":0.123456789123456781,"groups":[{"role":"Admin"}]}`)
	first := archive(t, s, cfg)
	put(t, s, "t", "r", `{"n":0.123456789123456782,"groups":[{"role":"User"}]}`)
	put(t, s, "t", "pending", `{"a":true}`) // this will be archived with revision two
	second := archive(t, s, cfg)
	put(t, s, "t", "unflushed", `{"a":false}`)
	put(t, s, "other", "protected", `{"n":1}`)
	ageHistory(t, s)
	before, err := s.ExecuteQuery(context.Background(), planCount(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 4)
	countPlan(t, s, before.Plan, 3) // physical maintenance does not invalidate current snapshots
	for _, old := range []*ExportResult{first, second} {
		if _, err = os.Stat(old.Manifest); !os.IsNotExist(err) {
			t.Fatalf("retired manifest remains: %v", err)
		}
	}
	status, err := s.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.Maintenance.ExpiredRevisions != 1 || status.Maintenance.CompletedJobs != 1 || status.Maintenance.DeletedObjects != 6 || status.PendingRevisions != 2 || status.PublishedBatches != 1 {
		t.Fatalf("%+v", status)
	}
	var dest string
	if err = s.db.QueryRow("SELECT destination FROM flush_batches WHERE state='published'").Scan(&dest); err != nil {
		t.Fatal(err)
	}
	if err = s.verifyCompaction(context.Background(), "flush_batch IN (SELECT batch_id FROM flush_batches WHERE state='published')", dest); err != nil {
		t.Fatal(err)
	}
	var manifest string
	if err = s.db.QueryRow("SELECT CAST(json AS VARCHAR) FROM read_json_objects(" + literal(dest+".manifest.json") + ")").Scan(&manifest); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(manifest, `"manifest_version":3`) || !strings.Contains(manifest, first.BatchID) {
		t.Fatal(manifest)
	}
	// A stable single output must not be rewritten on every timer tick.
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	status, _ = s.Status(context.Background())
	if status.Maintenance.CompletedJobs != 1 {
		t.Fatal(status)
	}
}

func TestRetentionStartsAtSupersessionAndKeepsTombstones(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "old-but-current", `{"value":1}`)
	_, err := s.db.Exec("UPDATE revisions SET ingested_at=?", time.Now().UTC().Add(-365*24*time.Hour).Format(time.RFC3339Nano))
	if err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	put(t, s, "t", "old-but-current", `{"value":2}`)
	archive(t, s, cfg)
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 2) // recently superseded, not one-year-old history
	_, err = s.Write(context.Background(), "t", []Input{{RecordID: "old-but-current"}}, true, "delete-retry")
	if err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	ageHistory(t, s)
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 1)
	_, err = s.Get(context.Background(), "t", "old-but-current")
	assertCode(t, err, "not_found")
	result := put(t, s, "t", "old-but-current", `{"value":3}`)
	if result.Revision != 4 {
		t.Fatal(result)
	}
	out, err := s.Write(context.Background(), "t", []Input{{RecordID: "old-but-current"}}, true, "delete-retry")
	if err != nil || out.Results[0].Revision != 3 {
		t.Fatalf("retry lost: %+v %v", out, err)
	}
	record, err := s.Get(context.Background(), "t", "old-but-current")
	if err != nil || record.Revision != 4 {
		t.Fatalf("replay changed head: %+v %v", record, err)
	}
}

func TestMaintenanceRestartStagedAndConcurrentReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"value":1}`)
	archive(t, s, cfg)
	put(t, s, "t", "r", `{"value":2}`)
	archive(t, s, cfg)
	ageHistory(t, s)
	j, err := s.stageMaintenance(context.Background(), cfg, time.Now().UTC())
	if err != nil || j == nil {
		t.Fatalf("%+v %v", j, err)
	}
	// Partial output exists; publication hasn't happened and old sources remain live.
	if _, err = s.db.Exec("COPY (SELECT 'partial' AS value) TO " + literal(j.Destination+".parquet") + " (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	put(t, s, "t", "r", `{"value":3}`)
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 2) // frozen keep-set retains revision two; three is unflushed
	r, err := s.Get(context.Background(), "t", "r")
	if err != nil || r.Revision != 3 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestMaintenanceCleanupResumeAndReferenceGuard(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	for i := 0; i < 2; i++ {
		put(t, s, "t", fmt.Sprint(i), `{"value":1}`)
		archive(t, s, cfg)
	}
	j, err := s.stageMaintenance(context.Background(), cfg, time.Now().UTC())
	if err != nil || j == nil {
		t.Fatalf("%+v %v", j, err)
	}
	if err = s.publishMaintenance(context.Background(), *j); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after a successful exact DELETE but before recording it.
	var dest, suffix string
	if err = s.db.QueryRow("SELECT destination,suffix FROM maintenance_gc WHERE job_id=? LIMIT 1", j.ID).Scan(&dest, &suffix); err != nil {
		t.Fatal(err)
	}
	if err = s.deleteOwnedObject(context.Background(), dest+suffix); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	wrong := cfg
	wrong.Destination = filepath.Join(t.TempDir(), "unrelated")
	if err = s.Maintain(context.Background(), wrong); err == nil {
		t.Fatal("accepted changed destination")
	}
	wrong = cfg
	wrong.HistoryRetention = 48 * time.Hour
	if err = s.Maintain(context.Background(), wrong); err == nil {
		t.Fatal("accepted changed policy")
	}
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	st, _ := s.Status(context.Background())
	if st.Maintenance.PendingJobs != 0 || st.Maintenance.DeletedObjects != 6 {
		t.Fatal(st)
	}
	// A forged active-batch GC reference is rejected before deleting any object.
	if _, err = s.db.Exec("UPDATE maintenance_jobs SET state='cleanup' WHERE job_id=?", j.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("INSERT INTO maintenance_gc VALUES (?,?,?,'.parquet',FALSE)", j.ID, j.ID, j.Destination); err != nil {
		t.Fatal(err)
	}
	if err = s.Maintain(context.Background(), cfg); err == nil {
		t.Fatal("deleted an active batch")
	}
	if _, err = os.Stat(j.Destination + ".parquet"); err != nil {
		t.Fatal(err)
	}
}

func TestMaintenanceZeroKeepAndInputBounds(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	cfg.MaxRows = 1
	put(t, s, "t", "r", `1`)
	archive(t, s, cfg)
	put(t, s, "t", "r", `2`)
	archive(t, s, cfg)
	ageHistory(t, s)
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 1)
	st, _ := s.Status(context.Background())
	if st.PublishedBatches != 1 || st.Maintenance.ExpiredRevisions != 1 || st.Maintenance.DeletedObjects != 6 {
		t.Fatal(st)
	}
	// No partial retirement of a source whose complete input exceeds the budget.
	put(t, s, "t", "r", `3`)
	archive(t, s, cfg)
	ageHistory(t, s)
	cfg.MaxBytes = 1
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 2)
	st, _ = s.Status(context.Background())
	if st.Maintenance.OversizedBatches != 2 {
		t.Fatal(st)
	}
}

func TestMaintenanceFailedExportAndBoundedCleanup(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	for i := 0; i < 12; i++ {
		put(t, s, "t", fmt.Sprint(i), `{"value":1}`)
		archive(t, s, cfg)
	}
	j, err := s.stageMaintenance(context.Background(), cfg, time.Now().UTC())
	if err != nil || j == nil {
		t.Fatalf("%+v %v", j, err)
	}
	// A directory at the reserved output filename forces export failure.
	if err = os.Mkdir(j.Destination+".parquet", 0700); err != nil {
		t.Fatal(err)
	}
	if err = s.Maintain(context.Background(), cfg); err == nil {
		t.Fatal("export unexpectedly succeeded")
	}
	st, _ := s.Status(context.Background())
	if st.PublishedBatches != 12 || st.Maintenance.PendingJobs != 1 || st.Maintenance.DeletedObjects != 0 || st.Maintenance.LastError == nil {
		t.Fatal(st)
	}
	if err = os.Rename(j.Destination+".parquet", j.Destination+".test-obstruction"); err != nil {
		t.Fatal(err)
	}
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	st, _ = s.Status(context.Background())
	if st.PublishedBatches != 1 || st.Maintenance.PendingJobs != 1 || st.Maintenance.DeletedObjects != 32 {
		t.Fatal(st)
	}
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	st, _ = s.Status(context.Background())
	if st.Maintenance.PendingJobs != 0 || st.Maintenance.DeletedObjects != 36 || st.Maintenance.LastError != nil {
		t.Fatal(st)
	}
	revisionCount(t, s, 12)
	// Correct row counts alone must not allow altered payloads to pass verification.
	if _, err = s.db.Exec(`COPY (SELECT tenant_id,record_id,revision,snapshot,payload_hash,CAST('null' AS JSON) AS data,CAST(metadata AS JSON) AS metadata,deleted,ingested_at,source_observed_at FROM revisions) TO ` + literal(j.Destination+".parquet") + ` (FORMAT PARQUET)`); err != nil {
		t.Fatal(err)
	}
	if err = s.verifyCompaction(context.Background(), "TRUE", j.Destination); err == nil {
		t.Fatal("verification accepted altered data")
	}
}

func TestOwnedCleanupPaths(t *testing.T) {
	id := strings.Repeat("a", 32)
	for _, root := range []string{"s3://bucket/batches", filepath.Join(t.TempDir(), "batches")} {
		if err := ownedDestination(root, root+"/"+id, id); err != nil {
			t.Fatal(err)
		}
		for _, dest := range []string{root, root + "/../" + id, root + "/" + id + "/other", root + "-unrelated/" + id} {
			if err := ownedDestination(root, dest, id); err == nil {
				t.Fatalf("accepted %s", dest)
			}
		}
	}
	for _, root := range []string{"/", "s3://bucket", "s3://bucket/../source", "s3://bucket/prefix?versionId=x"} {
		if err := ownedDestination(root, strings.TrimRight(root, "/")+"/"+id, id); err == nil {
			t.Fatalf("accepted root %s", root)
		}
	}
}

func TestSupersessionMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `1`)
	put(t, s, "t", "r", `2`)
	if _, err = s.db.Exec("ALTER TABLE revisions DROP COLUMN superseded_at"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var currentNull, oldSet int64
	if err = s.db.QueryRow("SELECT count(*) FILTER(WHERE revision=2 AND superseded_at IS NULL),count(*) FILTER(WHERE revision=1 AND superseded_at IS NOT NULL) FROM revisions").Scan(&currentNull, &oldSet); err != nil || currentNull != 1 || oldSet != 1 {
		t.Fatalf("%d %d %v", currentNull, oldSet, err)
	}
}

func TestMaintenanceS3(t *testing.T) {
	endpoint := os.Getenv("TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("Compose supplies MinIO")
	}
	s := newStore(t)
	if err := s.ConfigureS3(context.Background(), endpoint, os.Getenv("TEST_S3_ACCESS_KEY"), os.Getenv("TEST_S3_SECRET_KEY"), "us-east-1"); err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	cfg.Destination = "s3://" + os.Getenv("TEST_S3_BUCKET") + "/maintenance-" + fmt.Sprintf("%x", randBytes())
	cfg.HistoryRetention = 0
	put(t, s, "t", "r", `{"value":0.123456789123456781}`)
	old := archive(t, s, cfg)
	put(t, s, "t", "r", `{"value":0.123456789123456782}`)
	archive(t, s, cfg)
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	revisionCount(t, s, 1)
	var count int64
	if err := s.db.QueryRow("SELECT count(*) FROM read_parquet(" + literal(strings.TrimSuffix(old.Manifest, ".manifest.json")+".parquet") + ")").Scan(&count); err == nil {
		t.Fatal("retired S3 object remains")
	}
	r, err := s.Get(context.Background(), "t", "r")
	if err != nil || !json.Valid(r.Data) {
		t.Fatalf("%+v %v", r, err)
	}
}
