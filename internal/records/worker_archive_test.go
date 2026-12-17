package records

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

func TestWorkersIndependentOfLocalRevisionPayload(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "a", `{"os":"Linux","n":0.123456789123456781,"items":[{"name":"A","score":1}]}`)
	archive(t, s, cfg)
	put(t, s, "t", "b", `{"os":"Windows","n":0.123456789123456782,"items":[{"name":"B","score":2}]}`)
	archive(t, s, cfg)
	f := fieldsByPath(t, s, "t")
	plans := []Plan{
		planCount(leaf(f[`$["os"]`], "eq", `"Windows"`)),
		planCount(leaf(f[`$["n"]`], "eq", `0.123456789123456782`)),
		planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: leaf(f[`$["items"][*]["name"]`], "eq", `"B"`)}}),
		planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: leaf(f[`$["items"][*]["score"]`], "eq", `2`)}}),
	}
	for _, p := range plans {
		train(t, s, p)
	}
	// Disposable proof: neither optimizer nor compaction may even bind r.data.
	if _, err := s.db.Exec("ALTER TABLE revisions DROP COLUMN data"); err != nil {
		t.Fatal(err)
	}
	optimizePasses(t, s, 8)
	var versions int
	if err := s.db.QueryRow("SELECT count(DISTINCT format_version) FROM file_synopses WHERE complete").Scan(&versions); err != nil || versions != 4 {
		t.Fatal("all four optimizer formats must build from archives", versions, err)
	}
	for _, p := range plans {
		out := compareReadRoutes(t, s, p)
		if out.Count == nil || *out.Count != 1 || out.ParquetFilesPruned != 1 {
			t.Fatal("archive-built summary changed exact answer/pruning", out)
		}
	}
	if err := s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		out := compareReadRoutes(t, s, p)
		if *out.Count != 1 || out.ParquetFiles != 1 {
			t.Fatal("archive compaction changed exact answer", out)
		}
	}
	comparePointRoutes(t, s, "t", "a")
	comparePointRoutes(t, s, "t", "b")
	optimizePasses(t, s, 4) // Retired summaries rebuild against replacement file.
	var temp int
	if err := s.db.QueryRow("SELECT count(*) FROM duckdb_tables() WHERE table_name='worker_archive_rows'").Scan(&temp); err != nil || temp != 0 {
		t.Fatal("worker temporary rows leaked", temp, err)
	}
}

func TestWorkerArchiveCorruptionBlocksBothWorkers(t *testing.T) {
	for _, change := range []string{
		"SELECT * FROM original WHERE false",
		"SELECT * FROM original UNION ALL SELECT * FROM original",
		"SELECT * REPLACE (CAST('null' AS JSON) AS data) FROM original",
		"SELECT * REPLACE (CAST('{\"wrong\":true}' AS JSON) AS metadata) FROM original",
		"SELECT * REPLACE ('other' AS tenant_id) FROM original",
		"SELECT * REPLACE (snapshot+1 AS snapshot) FROM original",
		"SELECT * REPLACE (NOT deleted AS deleted) FROM original",
		"SELECT * REPLACE ('wrong' AS ingested_at) FROM original",
		"SELECT * REPLACE ('wrong' AS source_observed_at) FROM original",
	} {
		t.Run(change, func(t *testing.T) {
			s := newStore(t)
			enableOptimizer(t, s)
			cfg := maintenanceConfig(t)
			scopedPut(t, s, "t", "r", "items", `{"os":"Linux"}`)
			first := archive(t, s, cfg)
			// Corrupt historical data too: whole-file verification cannot only
			// check current heads before deciding what to retain or summarize.
			put(t, s, "t", "r", `{"os":"Windows"}`)
			put(t, s, "t", "other", `{"os":"Linux"}`)
			archive(t, s, cfg)
			p := planCount(leaf(fieldsByPath(t, s, "t")[`$["os"]`], "eq", `"Windows"`))
			train(t, s, p)
			file := strings.TrimSuffix(first.Manifest, ".manifest.json") + ".parquet"
			if _, err := s.db.Exec("CREATE TABLE original AS SELECT * FROM read_parquet(?)", file); err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec("COPY (" + change + ") TO " + literal(file) + " (FORMAT PARQUET)"); err != nil {
				t.Fatal(err)
			}
			// The first archive has no current rows, so optimizer legitimately
			// skips it; maintenance must still reject its corrupt history.
			assertCode(t, s.Maintain(context.Background(), cfg), "archive_mismatch")
			var retired int
			if err := s.db.QueryRow("SELECT count(*) FROM flush_batches WHERE state='retired'").Scan(&retired); err != nil || retired != 0 {
				t.Fatal("failed verification retired sources", retired, err)
			}
			// Make the current archive equally corrupt to exercise optimizer.
			var current string
			if err := s.db.QueryRow("SELECT destination||'.parquet' FROM flush_batches WHERE batch_id!=?", first.BatchID).Scan(&current); err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec("CREATE OR REPLACE TABLE original AS SELECT * FROM read_parquet(?)", current); err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec("COPY (" + change + ") TO " + literal(current) + " (FORMAT PARQUET)"); err != nil {
				t.Fatal(err)
			}
			assertCode(t, s.Optimize(context.Background()), "archive_mismatch")
			var summaries int
			if err := s.db.QueryRow("SELECT count(*) FROM file_synopses").Scan(&summaries); err != nil || summaries != 0 {
				t.Fatal("bad input published a pruning summary", summaries, err)
			}
		})
	}
}

func TestWorkerPrivateCopyAndMissingFile(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"value":0.123456789123456781}`)
	file := archive(t, s, maintenanceConfig(t))
	want, err := s.Get(context.Background(), "t", "r")
	if err != nil {
		t.Fatal(err)
	}
	path := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err := s.stageWorkerArchives(context.Background(), []string{file.BatchID}); err != nil {
		t.Fatal(err)
	}
	defer s.clearWorkerArchives()
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	var raw string
	if err := s.db.QueryRow("SELECT data FROM worker_archive_rows").Scan(&raw); err != nil || raw != string(want.Data) {
		t.Fatal("verified private copy changed with external file", raw, err)
	}
	assertCode(t, s.stageWorkerArchives(context.Background(), []string{file.BatchID}), "archive_unavailable")
	s.clearWorkerArchives()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.stageWorkerArchives(ctx, []string{file.BatchID}); err == nil {
		t.Fatal("canceled archive staging succeeded")
	}
}

func TestWorkerTombstoneAndBudget(t *testing.T) {
	s := newStore(t)
	if _, err := s.Write(context.Background(), "t", []Input{{RecordID: "deleted"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	file := archive(t, s, maintenanceConfig(t))
	if err := s.stageWorkerArchives(context.Background(), []string{file.BatchID}); err != nil {
		t.Fatal("canonical tombstone rejected", err)
	}
	s.clearWorkerArchives()
	path := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if _, err := s.db.Exec("CREATE TABLE tombstone AS SELECT * FROM read_parquet(?)", path); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("COPY (SELECT * REPLACE (CAST('true' AS JSON) AS data) FROM tombstone) TO " + literal(path) + " (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	assertCode(t, s.stageWorkerArchives(context.Background(), []string{file.BatchID}), "archive_mismatch")
	s.clearWorkerArchives()
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	// Budget admission must fail before trying to open a missing object.
	if _, err := s.db.Exec("UPDATE archive_sizes SET payload_bytes=?", maxWorkerArchiveBytes); err != nil {
		t.Fatal(err)
	}
	assertCode(t, s.stageWorkerArchives(context.Background(), []string{file.BatchID}), "budget_exceeded")
	var tables int
	if err := s.db.QueryRow("SELECT count(*) FROM duckdb_tables() WHERE table_name='worker_archive_rows'").Scan(&tables); err != nil || tables != 0 {
		t.Fatal("over-budget staging materialized rows", tables, err)
	}
}

func TestMaintenanceDoesNotStageBeyondWorkerCap(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "a", "true")
	archive(t, s, cfg)
	put(t, s, "t", "b", "false")
	archive(t, s, cfg)
	// Metadata-only oversized fixture; do not allocate hundreds of MiB of data.
	for _, table := range []string{"revisions", "archive_sizes"} {
		if _, err := s.db.Exec("UPDATE "+table+" SET payload_bytes=?", int64(140<<20)); err != nil {
			t.Fatal(err)
		}
	}
	cfg.MaxBytes = 512 << 20
	j, err := s.stageMaintenance(context.Background(), cfg, time.Now().UTC())
	if err != nil || j != nil {
		t.Fatal("staged a bundle that cannot fit the worker cap", j, err)
	}
}
