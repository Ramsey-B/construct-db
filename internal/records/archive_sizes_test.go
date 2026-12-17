package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func saveTestArchiveSize(t *testing.T, s *Store, id string) {
	t.Helper()
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = saveArchiveSize(context.Background(), tx, id); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func checkArchiveSizes(t *testing.T, s *Store) {
	t.Helper()
	var invalid int
	if err := s.db.QueryRow(`SELECT count(*) FROM revisions WHERE payload_bytes IS DISTINCT FROM octet_length(encode(data)) OR metadata_bytes IS DISTINCT FROM octet_length(encode(metadata))`).Scan(&invalid); err != nil || invalid != 0 {
		t.Fatal("revision sizes differ from canonical bytes", invalid, err)
	}
	rows, err := s.db.Query("SELECT batch_id FROM flush_batches WHERE state='published'")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, id := range ids {
		var want int64
		if err = s.db.QueryRow("SELECT sum(octet_length(encode(data))+octet_length(encode(metadata))+4096) FROM revisions WHERE flush_batch=?", id).Scan(&want); err != nil {
			t.Fatal(err)
		}
		got, err := s.archiveBytesLocked(context.Background(), []string{id})
		if err != nil || got != want {
			t.Fatal("archive cost differs from raw scan", got, want, err)
		}
		total += want
	}
	if got, err := s.archiveBytesLocked(context.Background(), ids); err != nil || got != total {
		t.Fatal(got, total, err)
	}
	if err = s.db.QueryRow("SELECT count(*) FROM archive_sizes a JOIN flush_batches b USING(batch_id) WHERE b.state='retired'").Scan(&invalid); err != nil || invalid != 0 {
		t.Fatal("retired size rows were not removed", invalid, err)
	}
}

func TestArchiveSizesLifecycle(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	cfg := maintenanceConfig(t)
	write := func(raw, meta string) {
		t.Helper()
		if _, err := s.Write(ctx, "t", []Input{{RecordID: "r", Data: json.RawMessage(raw), Metadata: json.RawMessage(meta)}}, false, ""); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"n":0.123456789123456781,"name":"日本語😀"}`, `{"collection":"ü"}`)
	checkArchiveSizes(t, s)
	archive(t, s, cfg)
	checkArchiveSizes(t, s)
	write(`{"n":0.123456789123456781,"name":"日本語😀"}`, `{"collection":"ü"}`)
	write(`{"n":1}`, `{"collection":"elsewhere"}`)
	archive(t, s, cfg)
	checkArchiveSizes(t, s)
	if _, err := s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, "delete"); err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	checkArchiveSizes(t, s)
	cfg.HistoryRetention = 0
	if err := s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	checkArchiveSizes(t, s)
	write(`null`, `{}`)
	archive(t, s, cfg)
	if err := s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	checkArchiveSizes(t, s)
	comparePointRoutes(t, s, "t", "r")
}

func TestArchiveSizesMigrationAndResume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	for i := 0; i < 67; i++ {
		put(t, s, "t", fmt.Sprint(i), fmt.Sprintf(`{"name":"é","n":%d}`, i))
	}
	archive(t, s, cfg)
	before := comparePointRoutes(t, s, "t", "0")
	if _, err = s.db.Exec("DROP TABLE archive_sizes; ALTER TABLE revisions DROP COLUMN payload_bytes; ALTER TABLE revisions DROP COLUMN metadata_bytes"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	for attempt := 0; attempt < 3; attempt++ {
		s, err = Open(path)
		if err != nil {
			t.Fatal(err)
		}
		checkArchiveSizes(t, s)
		after := comparePointRoutes(t, s, "t", "0")
		if after.SnapshotID != before.SnapshotID || string(after.Data) != string(before.Data) {
			t.Fatal("migration changed record state")
		}
		if attempt == 0 {
			// Simulate one committed size page and a not-yet-built batch summary.
			if _, err = s.db.Exec("DELETE FROM archive_sizes; UPDATE revisions SET payload_bytes=NULL,metadata_bytes=NULL WHERE CAST(record_id AS INTEGER)>=32"); err != nil {
				t.Fatal(err)
			}
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestArchiveSizesPublicationRollback(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "a", "true")
	first := archive(t, s, cfg)
	put(t, s, "t", "b", "false")
	archive(t, s, cfg)
	j, err := s.stageMaintenance(context.Background(), cfg, time.Now().UTC())
	if err != nil || j == nil {
		t.Fatal(j, err)
	}
	// Invalid committed size metadata must prevent publication. Archive-backed
	// workers now detect this during input verification, before changing pointers.
	if _, err = s.db.Exec("UPDATE revisions SET payload_bytes=-1 WHERE record_id='a'"); err != nil {
		t.Fatal(err)
	}
	if err = s.publishMaintenance(context.Background(), *j); err == nil {
		t.Fatal("invalid size contribution was published")
	}
	var count int
	if err = s.db.QueryRow("SELECT count(*) FROM flush_batches WHERE batch_id=?", j.ID).Scan(&count); err != nil || count != 0 {
		t.Fatal("failed publication left a visible batch", count, err)
	}
	var pointer string
	if err = s.db.QueryRow("SELECT flush_batch FROM revisions WHERE record_id='a'").Scan(&pointer); err != nil || pointer != first.BatchID {
		t.Fatal("failed publication changed current pointer", pointer, err)
	}
	if _, err = s.db.Exec("UPDATE revisions SET payload_bytes=octet_length(encode(data))"); err != nil {
		t.Fatal(err)
	}
	checkArchiveSizes(t, s)
	if err = s.publishMaintenance(context.Background(), *j); err != nil {
		t.Fatal(err)
	}
	checkArchiveSizes(t, s)
}

func TestArchiveSizesMigrationRefusesMissingSource(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", "true")
	archive(t, s, maintenanceConfig(t))
	if _, err := s.db.Exec("DELETE FROM archive_sizes; UPDATE revisions SET payload_bytes=NULL,data=NULL"); err != nil {
		t.Fatal(err)
	}
	if err := s.initArchiveSizes(context.Background()); err == nil {
		t.Fatal("missing source became a zero-byte estimate")
	}
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM archive_sizes").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestArchiveSizesIndependentOfPayloads(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"value":1}`)
	archive(t, s, maintenanceConfig(t))
	want := comparePointRoutes(t, s, "t", "r")
	p := planCount(nil)
	before, err := s.ValidateQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	// Disposable fixture: remove both local revision JSON columns. Archive
	// preflight, verified point reads and structured reads must still succeed.
	if _, err = s.db.Exec("ALTER TABLE revisions DROP COLUMN data; ALTER TABLE revisions DROP COLUMN metadata"); err != nil {
		t.Fatal(err)
	}
	after, err := s.ValidateQuery(context.Background(), p)
	if err != nil || before.EstimatedScanBytes != after.EstimatedScanBytes || before.EstimatedArchiveBytes != after.EstimatedArchiveBytes {
		t.Fatal(before, after, err)
	}
	got, err := s.Get(context.Background(), "t", "r")
	if err != nil || string(got.Data) != string(want.Data) {
		t.Fatal(got, err)
	}
	countPlan(t, s, p, 1)
}

func TestArchiveSizesFailClosed(t *testing.T) {
	for _, mutation := range []string{
		"DELETE FROM archive_sizes", "UPDATE archive_sizes SET payload_bytes=NULL",
		"UPDATE archive_sizes SET payload_bytes=-1", "UPDATE archive_sizes SET metadata_bytes=0",
		"UPDATE archive_sizes SET row_count=row_count+1", "UPDATE archive_sizes SET tenant_id='other'",
		"UPDATE archive_sizes SET destination='wrong'", "UPDATE archive_sizes SET payload_bytes=9223372036854775807",
	} {
		t.Run(mutation, func(t *testing.T) {
			s := newStore(t)
			put(t, s, "t", "r", "true")
			archive(t, s, maintenanceConfig(t))
			if err := s.SetQueryReadMode("parquet"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec(mutation); err != nil {
				t.Fatal(err)
			}
			_, err := s.Get(context.Background(), "t", "r")
			assertCode(t, err, "archive_mismatch")
			_, err = s.ValidateQuery(context.Background(), planCount(nil))
			assertCode(t, err, "archive_mismatch")
		})
	}
	for _, sizes := range [][3]int64{{0, 0, 0}, {math.MaxInt64, 1, 2}, {1, math.MaxInt64, 2}, {1, 1, math.MaxInt64}} {
		if _, err := archiveLogicalBytes(sizes[0], sizes[1], sizes[2]); err == nil {
			t.Fatal("invalid archive sizes accepted", sizes)
		}
	}
}

// Metadata-only synthetic benchmark: cloned historical revisions intentionally
// do not correspond to a real exported file. Never execute queries against this
// fixture or treat it as an ingest/archive benchmark.
func BenchmarkArchiveByteAccounting(b *testing.B) {
	for _, n := range []int{1000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s, err := Open(filepath.Join(b.TempDir(), "sizes.duckdb"))
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			ctx := context.Background()
			raw := json.RawMessage(`"` + strings.Repeat("x", 2048) + `"`)
			if _, err = s.Write(ctx, "bench", []Input{{RecordID: "seed", Data: raw}}, false, ""); err != nil {
				b.Fatal(err)
			}
			if _, err = s.db.Exec("INSERT INTO revisions SELECT r.* REPLACE (i+2 AS revision) FROM revisions r CROSS JOIN range(?) v(i) WHERE revision=1", n-1); err != nil {
				b.Fatal(err)
			}
			if _, err = s.db.Exec("UPDATE revisions SET flush_batch='bench'; INSERT INTO flush_batches VALUES ('bench','bench',?,'/benchmark-only/bench','published','now','now')", n); err != nil {
				b.Fatal(err)
			}
			tx, err := s.db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			if err = saveArchiveSize(ctx, tx, "bench"); err != nil {
				tx.Rollback()
				b.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				b.Fatal(err)
			}
			want := int64(n) * int64(len(raw)+2+4096)
			for _, summary := range []bool{false, true} {
				b.Run(fmt.Sprintf("summary=%t", summary), func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						var got int64
						if summary {
							got, err = s.archiveBytesLocked(ctx, []string{"bench"})
						} else {
							err = s.db.QueryRowContext(ctx, "SELECT sum(octet_length(encode(data))+octet_length(encode(metadata))+4096) FROM revisions WHERE flush_batch='bench'").Scan(&got)
						}
						if err != nil || got != want {
							b.Fatal(got, want, err)
						}
					}
				})
			}
		})
	}
}
