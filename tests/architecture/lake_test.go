// Package architecture contains opt-in backend qualification probes, not the
// production API. Each reader below owns an independent OS process and DuckDB.
package architecture

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"

	_ "github.com/duckdb/duckdb-go/v2"
)

func TestInstallExtensions(t *testing.T) {
	if os.Getenv("ARCHITECTURE_INSTALL_EXTENSIONS") != "1" {
		t.Skip("image build only")
	}
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"ducklake", "postgres", "httpfs"} {
		if _, err := db.Exec("INSTALL " + name); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("LOAD " + name); err != nil {
			t.Fatal(err)
		}
	}
	checkQualifiedEngine(t, context.Background(), db)
}

// Reject silent extension drift on uncached builds. These versions are one
// qualified bundle, not a claim that arbitrary engine/extension upgrades work.
// Change them only as part of a new candidate qualification and retain its image.
func checkQualifiedEngine(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != "v1.5.5" {
		t.Fatalf("unqualified DuckDB version: %s", version)
	}
	for _, artifact := range []struct{ name, version string }{
		{"ducklake", "d8a1881e"},
		{"httpfs", "827222f"},
		{"postgres_scanner", "41223e5"},
	} {
		var got string
		if err := db.QueryRowContext(ctx, "SELECT extension_version FROM duckdb_extensions() WHERE loaded AND extension_name = ?", artifact.name).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != artifact.version {
			t.Fatalf("unqualified %s version: got %s want %s", artifact.name, got, artifact.version)
		}
	}
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func openLake(t *testing.T, ctx context.Context, schema string, create bool) *sql.DB {
	t.Helper()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close private lake engine: %v", err)
		}
	})
	db.SetMaxOpenConns(1) // Private to THIS process, not a shared application gate.
	if os.Getenv("ARCHITECTURE_INDEX_RANGES") == "1" || os.Getenv("ARCHITECTURE_INDEX_SKEW") == "1" {
		// Qualification candidate for bounded multi-file S3 writers. The default
		// 800-GB maximum implies ~80-MB multipart buffers per open file, even
		// though our target Parquet files are much smaller. Do not raise RAM.
		for _, q := range []string{"LOAD httpfs", "SET s3_uploader_max_filesize='50GB'", "SET s3_uploader_thread_limit=2", "SET partitioned_write_max_open_files=8"} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal("bounded range writer setup", err)
			}
		}
	}
	if os.Getenv("ARCHITECTURE_INDEX_SKEW") == "1" {
		if _, err := db.Exec("SET httpfs_connection_caching=true"); err != nil {
			t.Fatal("bounded HTTP connection reuse", err)
		}
	}
	metadataFilter := ""
	if !create {
		metadataFilter = ", META_SCHEMA " + quote(schema)
	}
	for _, stmt := range []string{
		"LOAD ducklake", "LOAD postgres", "LOAD httpfs",
		"CREATE SECRET (TYPE s3, KEY_ID " + quote(os.Getenv("PROBE_S3_KEY")) +
			", SECRET " + quote(os.Getenv("PROBE_S3_SECRET")) +
			", ENDPOINT " + quote(os.Getenv("PROBE_S3_ENDPOINT")) +
			", REGION 'us-east-1', URL_STYLE 'path', USE_SSL false, SCOPE 's3://architecture-probe/')",
		"ATTACH " + quote("ducklake:postgres:"+os.Getenv("PROBE_PG_DSN")) +
			" AS lake (DATA_PATH " + quote("s3://architecture-probe/"+schema+"/") +
			", METADATA_SCHEMA " + quote(schema) + metadataFilter + ", DATA_INLINING_ROW_LIMIT 0, CREATE_IF_NOT_EXISTS " + strconv.FormatBool(create) + ")",
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			// Do not print the statement: connection and secret setup contains credentials.
			t.Fatalf("probe setup failed: %v", err)
		}
	}
	return db
}

func runSQL(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		t.Fatalf("SQL failed: %v", err)
	}
}

// Keep maintenance's bound table scan alive through execution. The driver
// prepares statements separately; an implicit prepare transaction can end before
// DuckLake executes the scan. Use a real transaction, not a retry or ignored error.
func runMaintenance(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, stmt); err != nil {
		t.Fatalf("maintenance execution failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("maintenance commit failed: %v", err)
	}
}

const exactValue = "0.123456789123456781"
const rawValue = `{"number":0.123456789123456781,"members":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}`

// Check a single statement's snapshot, including correlated element semantics.
func checkState(t *testing.T, ctx context.Context, db *sql.DB, pinned bool) {
	t.Helper()
	var count, revision, otherRevision, generation, wrongElement, rightElement int
	var exact, raw string
	err := db.QueryRowContext(ctx, `SELECT
	 (SELECT count(*) FROM lake.records),
	 (SELECT revision FROM lake.records WHERE tenant='a' AND id='r'),
	 (SELECT revision FROM lake.records WHERE tenant='b' AND id='r'),
	 (SELECT generation FROM lake.publication),
	 (SELECT count(*) FROM lake.records r WHERE EXISTS
	   (SELECT 1 FROM unnest(r.members) AS e(member) WHERE member.name='A' AND member.role='Admin')),
	 (SELECT count(*) FROM lake.records r WHERE EXISTS
	   (SELECT 1 FROM unnest(r.members) AS e(member) WHERE member.name='A' AND member.role='User')),
	 (SELECT exact_number::VARCHAR FROM lake.records WHERE tenant='a' AND id='r'),
	 (SELECT raw_json FROM lake.records WHERE tenant='a' AND id='r')`).Scan(
		&count, &revision, &otherRevision, &generation, &wrongElement, &rightElement, &exact, &raw)
	if err != nil {
		t.Fatal(err)
	}
	wantCount := 2
	if generation == 0 {
		wantCount = 3
	}
	if count != wantCount || revision != generation+1 || otherRevision != 1 || wrongElement != 0 || rightElement != count || exact != exactValue || raw != rawValue || (pinned && generation != 0) {
		t.Fatalf("inconsistent result: count=%d revision=%d generation=%d array=%d/%d exact=%s pinned=%t",
			count, revision, generation, wrongElement, rightElement, exact, pinned)
	}
}

func TestLakeReaderProcess(t *testing.T) {
	mode := os.Getenv("PROBE_READER_MODE")
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || mode == "" {
		t.Skip("subprocess helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := openLake(t, ctx, os.Getenv("PROBE_SCHEMA"), false)
	if mode == "pinned" {
		runSQL(t, ctx, db, "BEGIN TRANSACTION")
		defer db.Exec("ROLLBACK")
	}
	checkState(t, ctx, db, mode == "pinned")
	if err := os.WriteFile(os.Getenv("PROBE_READY"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	queries := 0
	for {
		if _, err := os.Stat(os.Getenv("PROBE_STOP")); err == nil {
			break
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		checkState(t, ctx, db, mode == "pinned")
		queries++
	}
	if queries == 0 {
		t.Fatal("reader performed no queries while writer was active")
	}
	t.Logf("reader=%s queries=%d", mode, queries)
}

func TestLakeProcessIsolation(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("requires isolated architecture Compose stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	schema := fmt.Sprintf("probe_%d", time.Now().UnixNano())
	db := openLake(t, ctx, schema, true)
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("DuckDB=%s schema=%s", version, schema)
	rows, err := db.QueryContext(ctx, "SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded AND (extension_name IN ('ducklake','httpfs') OR extension_name LIKE 'postgres%') ORDER BY extension_name")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var name, version string
		if err := rows.Scan(&name, &version); err != nil {
			t.Fatal(err)
		}
		t.Logf("extension=%s version=%s", name, version)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	checkQualifiedEngine(t, ctx, db)
	runSQL(t, ctx, db, `BEGIN;
	 CREATE TABLE lake.records (tenant VARCHAR, id VARCHAR, revision BIGINT,
	   raw_json VARCHAR, exact_number DECIMAL(38,18), members STRUCT(name VARCHAR, role VARCHAR)[]);
	 CREATE TABLE lake.publication (generation BIGINT);
	 INSERT INTO lake.publication VALUES (0);
	 INSERT INTO lake.records SELECT tenant, id, 1,
	   '{"number":0.123456789123456781,"members":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}',
	   0.123456789123456781, [{'name':'A','role':'User'}, {'name':'B','role':'Admin'}]
	 FROM (VALUES ('a','r'), ('b','r'), ('a','victim')) t(tenant,id);
	 COMMIT`)
	var baseline int64
	if err := db.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	checkState(t, ctx, db, true)
	dir := t.TempDir()
	stop := filepath.Join(dir, "stop")
	type child struct {
		cmd    *exec.Cmd
		output *bytes.Buffer
		done   chan error
	}
	var children []child
	for _, mode := range []string{"pinned", "current"} {
		ready := filepath.Join(dir, mode)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLakeReaderProcess$", "-test.v")
		cmd.Env = append(os.Environ(), "PROBE_READER_MODE="+mode, "PROBE_SCHEMA="+schema, "PROBE_READY="+ready, "PROBE_STOP="+stop)
		out := &bytes.Buffer{}
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		children = append(children, child{cmd, out, done})
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		deadline := time.Now().Add(20 * time.Second)
		for {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("reader exited before ready: %v\n%s", err, out)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("reader startup exceeded 20s")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	start := time.Now()
	maintenance := 0
	maintenanceCommits := 0
	for generation := 1; generation <= 12; generation++ {
		// A single publisher owns replacements in this probe. It does NOT test
		// production fencing, outbox replay, inference, or concurrent publishers.
		runSQL(t, ctx, db, fmt.Sprintf(`BEGIN;
		 DELETE FROM lake.records WHERE tenant='a' AND id='r';
		 INSERT INTO lake.records VALUES ('a','r',%d,%s,
		   0.123456789123456781, [{'name':'A','role':'User'}, {'name':'B','role':'Admin'}]);
		 DELETE FROM lake.records WHERE tenant='a' AND id='victim';
		 UPDATE lake.publication SET generation=%d;
		 COMMIT`, generation+1, quote(rawValue), generation))
		if generation%4 == 0 {
			var before, after int64
			if err := db.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&before); err != nil {
				t.Fatal(err)
			}
			// Replacements leave delete files; a merge alone may have no eligible
			// inputs. Exercise the documented rewrite-then-merge maintenance path.
			runMaintenance(t, ctx, db, "CALL ducklake_rewrite_data_files('lake', 'records', delete_threshold => 0.5)")
			runMaintenance(t, ctx, db, "CALL ducklake_merge_adjacent_files('lake', 'records')")
			if err := db.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&after); err != nil {
				t.Fatal(err)
			}
			if after > before {
				maintenanceCommits++
			}
			maintenance++
		}
	}
	if err := os.WriteFile(stop, []byte("stop"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, c := range children {
		if err := <-c.done; err != nil {
			t.Fatalf("reader failed: %v\n%s", err, c.output)
		}
		t.Log(c.output.String())
	}
	checkState(t, ctx, db, false)
	var oldCount int
	if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM lake.records AT (VERSION => %d)", baseline)).Scan(&oldCount); err != nil || oldCount != 3 {
		t.Fatalf("old snapshot unavailable or incorrect: count=%d error=%v", oldCount, err)
	}
	reopened := openLake(t, ctx, schema, false)
	checkState(t, ctx, reopened, false)
	runSQL(t, ctx, reopened, "BEGIN; DELETE FROM lake.records; ROLLBACK")
	checkState(t, ctx, reopened, false)
	if maintenanceCommits == 0 {
		t.Fatal("all maintenance calls were no-ops; this does not qualify concurrent maintenance")
	}
	t.Logf("publication_commits=12 maintenance_passes=%d maintenance_passes_with_commits=%d elapsed=%s; no reader pause; not a throughput benchmark", maintenance, maintenanceCommits, time.Since(start))
}
