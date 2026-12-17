package records

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
)

func reclamationFixture(t *testing.T) (string, []Input, BatchResult) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "source.duckdb")
	s, err := OpenWithOptions(ctx, path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var inputs []Input
	for i := 0; i < 16; i++ {
		inputs = append(inputs, Input{RecordID: fmt.Sprint(i), Data: json.RawMessage(fmt.Sprintf(`{"n":%d,"exact":0.123456789123456781,"items":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}`, i))})
	}
	seed, err := s.Write(ctx, "t", inputs, false, "seed")
	if err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	if _, err = s.PutDescription(ctx, "meaning", DescriptionWrite{CatalogMutation: CatalogMutation{TenantID: "t", ExpectedRevision: &zero, IdempotencyKey: "meaning"}, Description: DescriptionBody{TenantWide: true, Text: "A generic test dataset."}}); err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	cfg.HistoryRetention = 0
	archive(t, s, cfg)
	evict(t, s)
	put(t, s, "t", "0", `{"n":99,"exact":0.123456789123456782,"items":[]}`)
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "1"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	evict(t, s)
	if err = s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "pending", `{"n":999}`)
	enableOptimizer(t, s)
	train(t, s, numericPlan(t, s, `$["n"]`, "eq", "99"))
	optimizePasses(t, s, 1)
	if _, err = s.db.Exec(`CREATE INDEX extra_record_index ON heads(record_id);
CREATE TABLE "odd""name"(value VARCHAR);
INSERT INTO "odd""name" VALUES (NULL),('duplicate'),('duplicate');`); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	return path, inputs, seed
}

func TestReclaimedCopyPreservesCatalogAndQueries(t *testing.T) {
	ctx := context.Background()
	path, inputs, seed := reclamationFixture(t)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copy, err := RebuildCatalogCopy(ctx, path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if !copy.Verified || copy.Tables < 20 || copy.CopyBytes <= 0 {
		t.Fatal(copy)
	}
	after, err := os.ReadFile(path)
	if err != nil || sha256.Sum256(before) != sha256.Sum256(after) {
		t.Fatal("copy changed source bytes", err)
	}
	a, err := OpenWithOptions(ctx, path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := OpenWithOptions(ctx, copy.Path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, id := range []string{"0", "2", "pending"} {
		x, e := a.Get(ctx, "t", id)
		y, f := b.Get(ctx, "t", id)
		if e != nil || f != nil || !reflect.DeepEqual(x, y) {
			t.Fatal(id, x, y, e, f)
		}
	}
	x, err := a.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	y, err := b.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil || !reflect.DeepEqual(x, y) {
		t.Fatal("catalog changed", err)
	}
	for _, s := range []*Store{a, b} {
		countPlan(t, s, planCount(nil), 16)
		countPlan(t, s, numericPlan(t, s, `$["exact"]`, "eq", "0.123456789123456781"), 14)
		f := fieldsByPath(t, s, "t")
		countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"][*]["name"]`].ParentArrayID, Where: &Predicate{And: []*Predicate{leaf(f[`$["items"][*]["name"]`], "eq", `"A"`), leaf(f[`$["items"][*]["role"]`], "eq", `"Admin"`)}}}}), 0)
		_, err = s.Get(ctx, "t", "1")
		assertCode(t, err, "not_found")
		replay, e := s.Write(ctx, "t", inputs, false, "seed")
		if e != nil || !reflect.DeepEqual(seed, replay) {
			t.Fatal("replay protection changed", e)
		}
		checkPayloadBudget(t, s, 9) // Canonical pending {"n":999}.
	}
}

func TestReclaimedCopyVerificationFailures(t *testing.T) {
	for _, mutation := range []string{
		"DELETE FROM reclaim_target.main.heads",
		"UPDATE reclaim_target.main.requests SET result='{}'",
		"DROP INDEX reclaim_target.main.extra_record_index",
		"INSERT INTO reclaim_target.main.\"odd\"\"name\" VALUES ('duplicate')",
	} {
		t.Run(mutation, func(t *testing.T) {
			path, _, _ := reclamationFixture(t)
			out, err := rebuildCatalogCopy(context.Background(), path, t.TempDir(), func(db *sql.DB) error { _, err := db.Exec(mutation); return err })
			assertCode(t, err, "archive_mismatch")
			if out == nil || out.Verified {
				t.Fatal(out)
			}
			if _, err = os.Stat(filepath.Join(out.Directory, "catalog.duckdb")); !os.IsNotExist(err) {
				t.Fatal("failed copy was published", err)
			}
		})
	}
}

func TestReclaimedCopyCancellationAndUnsafeInputs(t *testing.T) {
	path, _, _ := reclamationFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	out, err := rebuildCatalogCopy(ctx, path, t.TempDir(), func(*sql.DB) error { cancel(); return nil })
	if err == nil || out == nil || out.Verified {
		t.Fatal(out, err)
	}
	if _, err = os.Stat(filepath.Join(out.Directory, "catalog.duckdb")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if _, err = RebuildCatalogCopy(ctx, path, t.TempDir()); err != context.Canceled {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "alias.duckdb")
	if err = os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err = RebuildCatalogCopy(context.Background(), link, t.TempDir()); err == nil {
		t.Fatal("symlink source accepted")
	}
	s, err := OpenWithOptions(context.Background(), path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "new", `{}`)
	if _, err = RebuildCatalogCopy(context.Background(), path, t.TempDir()); err == nil {
		t.Fatal("active source accepted")
	}
	s.Close()
}

func TestReclaimedCopyInterruptedProcess(t *testing.T) {
	if os.Getenv("TEST_RECLAIM_CRASH") == "1" {
		_, err := rebuildCatalogCopy(context.Background(), os.Getenv("TEST_RECLAIM_SOURCE"), os.Getenv("TEST_RECLAIM_PARENT"), func(*sql.DB) error { os.Exit(29); return nil })
		t.Fatal("expected forced exit", err)
	}
	path, _, _ := reclamationFixture(t)
	parent := t.TempDir()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestReclaimedCopyInterruptedProcess$")
	cmd.Env = append(os.Environ(), "TEST_RECLAIM_CRASH=1", "TEST_RECLAIM_SOURCE="+path, "TEST_RECLAIM_PARENT="+parent)
	if raw, err := cmd.CombinedOutput(); err == nil || cmd.ProcessState.ExitCode() != 29 {
		t.Fatalf("%s %v", raw, err)
	}
	entries, err := os.ReadDir(parent)
	if err != nil || len(entries) != 1 {
		t.Fatal(entries, err)
	}
	if _, err = os.Stat(filepath.Join(parent, entries[0].Name(), "catalog.duckdb")); !os.IsNotExist(err) {
		t.Fatal("crash published final filename", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || sha256.Sum256(before) != sha256.Sum256(after) {
		t.Fatal("crash changed source", err)
	}
	out, err := RebuildCatalogCopy(context.Background(), path, parent)
	if err != nil || !out.Verified {
		t.Fatal(out, err)
	}
}

func TestReclaimedCopyUnsupportedObjectsAndBounds(t *testing.T) {
	for _, ddl := range []string{"CREATE VIEW extra_view AS SELECT 1 AS n", "CREATE TYPE extra_enum AS ENUM ('a','b')"} {
		t.Run(ddl, func(t *testing.T) {
			path, _, _ := reclamationFixture(t)
			db, err := sql.Open("duckdb", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(ddl); err != nil {
				db.Close()
				t.Fatal(err)
			}
			db.Close()
			if out, err := RebuildCatalogCopy(context.Background(), path, t.TempDir()); err == nil || out != nil {
				t.Fatal("unsupported catalog object accepted", out, err)
			}
		})
	}
	path := filepath.Join(t.TempDir(), "oversized.duckdb")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Truncate(maxReclamationSourceBytes + 1); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()
	_, err = RebuildCatalogCopy(context.Background(), path, t.TempDir())
	assertCode(t, err, "budget_exceeded")
}
