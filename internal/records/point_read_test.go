package records

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func comparePointRoutes(t *testing.T, s *Store, tenant, id string) Record {
	t.Helper()
	if err := s.SetQueryReadMode("heads"); err != nil {
		t.Fatal(err)
	}
	want, err := s.Get(context.Background(), tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(context.Background(), tenant, id)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("point routes differ: got=%+v want=%+v err=%v", got, want, err)
	}
	return got
}

func TestPointReadLifecycle(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	ctx := context.Background()
	a := `{"n":0.123456789123456781,"items":[1,null,{"x":true}]}`
	b := `{"n":0.123456789123456782}`
	put(t, s, "t", "r", a)
	put(t, s, "other", "r", `{"foreign":true}`)
	comparePointRoutes(t, s, "t", "r")
	archive(t, s, cfg)
	for {
		next, err := s.Flush(ctx, ExportConfig{Destination: cfg.Destination, MaxRows: 100, MaxBytes: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		if next == nil {
			break
		}
	}
	comparePointRoutes(t, s, "t", "r")
	comparePointRoutes(t, s, "other", "r")
	// Unchanged observations preserve archive pointers, but update head times.
	put(t, s, "t", "r", a)
	comparePointRoutes(t, s, "t", "r")
	put(t, s, "t", "r", b)
	comparePointRoutes(t, s, "t", "r")
	archive(t, s, cfg)
	comparePointRoutes(t, s, "t", "r")
	cfg.HistoryRetention = 0
	if err := s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	comparePointRoutes(t, s, "t", "r")
	if _, err := s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(ctx, "t", "r")
	assertCode(t, err, "not_found")
	put(t, s, "t", "r", "null")
	comparePointRoutes(t, s, "t", "r")
	archive(t, s, cfg)
	comparePointRoutes(t, s, "t", "r")
	// Neither history nor another tenant may satisfy an unknown identity.
	_, err = s.Get(ctx, "unknown", "r")
	assertCode(t, err, "not_found")
}

func TestPointReadArchiveIsSource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "point.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"n":0.123456789123456781}`)
	archive(t, s, cfg)
	want := comparePointRoutes(t, s, "t", "r")
	// Disposable fixture only: poison the unused local payload to prove routing.
	if _, err = s.db.Exec("UPDATE heads SET data='null'"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(context.Background(), "t", "r")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("archive/restart changed committed bytes or metadata", got, err)
	}
}

func TestPointReadFailsClosed(t *testing.T) {
	for _, change := range []string{
		"SELECT * FROM fixture WHERE false",
		"SELECT * FROM fixture UNION ALL SELECT * FROM fixture",
		"SELECT * REPLACE (CAST('{\"wrong\":true}' AS JSON) AS data) FROM fixture",
		"SELECT * REPLACE ('sha256:wrong' AS payload_hash) FROM fixture",
		"SELECT * REPLACE (CAST('{\"wrong\":true}' AS JSON) AS metadata) FROM fixture",
		"SELECT * REPLACE (true AS deleted) FROM fixture",
		"SELECT * REPLACE (snapshot+1 AS snapshot) FROM fixture",
		"SELECT * REPLACE (revision+1 AS revision) FROM fixture",
		"SELECT * REPLACE ('other' AS tenant_id) FROM fixture",
		"SELECT * REPLACE (NULL::JSON AS data) FROM fixture",
		"SELECT * REPLACE (CAST('\"'||repeat('x',1048576)||'\"' AS JSON) AS data) FROM fixture",
	} {
		t.Run(change, func(t *testing.T) {
			s := newStore(t)
			cfg := maintenanceConfig(t)
			put(t, s, "t", "r", `{"value":1}`)
			out := archive(t, s, cfg)
			path := strings.TrimSuffix(out.Manifest, ".manifest.json") + ".parquet"
			if _, err := s.db.Exec("CREATE TABLE fixture AS SELECT * FROM read_parquet(?)", path); err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec("COPY (" + change + ") TO " + literal(path) + " (FORMAT PARQUET)"); err != nil {
				t.Fatal(err)
			}
			if err := s.SetQueryReadMode("parquet"); err != nil {
				t.Fatal(err)
			}
			_, err := s.Get(context.Background(), "t", "r")
			assertCode(t, err, "archive_mismatch")
		})
	}
}

func TestPointReadMissingArchiveAndOverlay(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", "true")
	out := archive(t, s, cfg)
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	path := strings.TrimSuffix(out.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(context.Background(), "t", "r")
	assertCode(t, err, "archive_unavailable")
	// A pending replacement never consults the prior revision's missing file.
	put(t, s, "t", "r", "false")
	comparePointRoutes(t, s, "t", "r")
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "r"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(context.Background(), "t", "r")
	assertCode(t, err, "not_found")
}

func TestPointReadPointerAndBudget(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", "true")
	id := strings.Repeat("b", 32)
	dest := cfg.Destination + "/" + id
	if _, err := s.db.Exec("INSERT INTO flush_batches VALUES (?,'t',1,?,'staged','now',NULL)", id, dest); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE revisions SET flush_batch=?", id); err != nil {
		t.Fatal(err)
	}
	comparePointRoutes(t, s, "t", "r") // Staged objects are not readable yet.
	for _, state := range []string{"retired", "invalid"} {
		if _, err := s.db.Exec("UPDATE flush_batches SET state=?", state); err != nil {
			t.Fatal(err)
		}
		_, err := s.Get(context.Background(), "t", "r")
		assertCode(t, err, "archive_mismatch")
	}
	if _, err := s.db.Exec("UPDATE flush_batches SET state='published',destination=?", cfg.Destination+"/*/"+id); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(context.Background(), "t", "r")
	assertCode(t, err, "archive_mismatch")
	if _, err = s.db.Exec("UPDATE flush_batches SET destination=?", dest); err != nil {
		t.Fatal(err)
	}
	// Clone historical rows only in this disposable fixture. Their full-file
	// logical cost must reject before attempting the nonexistent archive.
	if _, err = s.db.Exec("INSERT INTO revisions SELECT r.* REPLACE (i+2 AS revision) FROM revisions r CROSS JOIN range(66000) v(i) WHERE revision=1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE flush_batches SET row_count=66001"); err != nil {
		t.Fatal(err)
	}
	saveTestArchiveSize(t, s, id)
	_, err = s.Get(context.Background(), "t", "r")
	assertCode(t, err, "budget_exceeded")
	if _, err = s.db.Exec("DELETE FROM revisions WHERE revision>1; DELETE FROM flush_batches"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(context.Background(), "t", "r")
	assertCode(t, err, "archive_mismatch")
	if _, err = s.db.Exec("DELETE FROM revisions"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(context.Background(), "t", "r")
	assertCode(t, err, "archive_mismatch")
}
