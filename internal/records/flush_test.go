package records

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPartialObjectRetryAndByteLimit(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	put(t, s, "t", "first", `{"v":1e10000}`)
	put(t, s, "t", "second", `"second"`)
	dest := filepath.Join(t.TempDir(), "batches")
	// Seed the same durable staged-job boundary the worker uses, then obstruct
	// the Parquet path. Raw export succeeds, Parquet fails, and restart must retry.
	id := "test-partial"
	if _, err := s.db.Exec("UPDATE revisions SET flush_batch=? WHERE record_id='first'", id); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(dest, id)
	if _, err := s.db.Exec("INSERT INTO flush_batches VALUES (?, 't', 1, ?, 'staged', 'now', NULL)", id, base); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(base+".parquet", 0700); err != nil {
		t.Fatal(err)
	}
	cfg := ExportConfig{Destination: dest, MaxRows: 10, MaxBytes: 1}
	if _, err := s.Flush(ctx, cfg); err == nil {
		t.Fatal("expected obstructed Parquet failure")
	}
	if _, err := os.Stat(base + ".jsonl.zst"); err != nil {
		t.Fatal("raw object was not written before failure", err)
	}
	if err := os.Remove(base + ".parquet"); err != nil {
		t.Fatal(err)
	} // Empty test-owned directory only.
	out, err := s.Flush(ctx, cfg)
	if err != nil || out.BatchID != id {
		t.Fatalf("%+v %v", out, err)
	}
	// Retry after manifest publication but before local acknowledgment is safe.
	if _, err = s.db.Exec("UPDATE flush_batches SET state='staged' WHERE batch_id=?", id); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Flush(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "third", `true`)
	out, err = s.Flush(ctx, cfg)
	if err != nil || out.Rows != 1 {
		t.Fatalf("byte limit should permit one oversized row for progress: %+v %v", out, err)
	}
	status, _ := s.Status(ctx)
	if status.PendingRevisions != 1 {
		t.Fatalf("byte-limited flush consumed additional rows: %+v", status)
	}
}

func TestArchivePreservesDecimalTokens(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	put(t, s, "t", "fraction", `{"n":0.123456789123456781}`)
	cfg := ExportConfig{Destination: filepath.Join(t.TempDir(), "batches"), MaxRows: 10, MaxBytes: 100000}
	out, err := s.Flush(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(cfg.Destination, out.BatchID)
	var parquet, raw string
	if err = s.db.QueryRow("SELECT CAST(data AS VARCHAR) FROM read_parquet(?)", base+".parquet").Scan(&parquet); err != nil {
		t.Fatal(err)
	}
	if err = s.db.QueryRow("SELECT CAST(json AS VARCHAR) FROM read_json_objects(?)", base+".jsonl.zst").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{parquet, raw} {
		if !strings.Contains(value, "123456789123456781e-18") {
			t.Fatalf("archive changed numeric token: %s", value)
		}
	}
}
