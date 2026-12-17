package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Explicit capacity regression: production-sized keys and a high-cardinality
// domain, unlike the low-cardinality repeated-array count fixture.
func TestProjectionHighCardinalityCapacity(t *testing.T) {
	if os.Getenv("PROJECTION_CAPACITY") != "1" {
		t.Skip("set PROJECTION_CAPACITY=1 for the bounded high-cardinality preflight")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	root := t.TempDir()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 8192, Threads: 1,
		RowGroupRows: 8192, TempDir: filepath.Join(root, "spill")}
	if err = os.MkdirAll(options.TempDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		t.Fatal(err)
	}
	const n = 5_400_000
	// All keys deliberately occupy one production first-nibble work unit.
	source := fmt.Sprintf(`SELECT 'volume-tenant' tenant,'collections_volume' namespace,
'arbitrary_collection' collection,repeat('a',64) field_id,'string' value_type,
'0'||lpad(to_hex(i),63,'0') value_digest,repeat('b',64) digest_key_id FROM range(%d) r(i)`, n)
	started := time.Now()
	artifact, err := buildMembershipProjectionRange(ctx, db, source, nil, root, options, 0)
	if err != nil {
		var staged interface{ BackgroundStage() string }
		if errors.As(err, &staged) {
			t.Logf("stage=%s", staged.BackgroundStage())
		}
		for cause := err; cause != nil; cause = errors.Unwrap(cause) {
			t.Logf("cause=%v", cause)
		}
		t.Fatalf("range build after %s: %+v", time.Since(started), err)
	}
	if artifact == nil || artifact.Rows != n {
		t.Fatalf("wrong rows: %+v", artifact)
	}
	// Isolate verification from reduction: a completed high-cardinality file
	// must verify even when another SQL sort/hash table could not possibly fit.
	if _, err = db.ExecContext(ctx, `SET max_temp_directory_size='1MiB'`); err != nil {
		t.Fatal(err)
	}
	verified, err := inspectMembershipProjection(ctx, db, artifact.Path, options.RowGroupRows)
	if err != nil || verified.Rows != n || verified.SHA256 != artifact.SHA256 {
		t.Fatalf("bounded reverify rows=%d err=%v", verified.Rows, err)
	}
	t.Logf("PROJECTION_CAPACITY rows=%d elapsed=%s memory_mib=%d spill_mib=%d", artifact.Rows, time.Since(started), options.MemoryMiB, options.SpillMiB)
}

func TestCountSummaryHighCardinalityCapacity(t *testing.T) {
	if os.Getenv("PROJECTION_CAPACITY") != "1" {
		t.Skip("set PROJECTION_CAPACITY=1 for high-cardinality preflight")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	root := t.TempDir()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 8192, Threads: 1, RowGroupRows: 8192, TempDir: filepath.Join(root, "spill")}
	if err = os.MkdirAll(options.TempDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		t.Fatal(err)
	}
	const n = 5_400_000
	source := fmt.Sprintf(`SELECT 'volume-tenant' tenant,'collections_volume' namespace,'arbitrary_collection' collection,
repeat('a',64) field_id,'string' value_type,lpad(to_hex(i),64,'0') value_digest,repeat('b',64) digest_key_id,
md5(i::VARCHAR) record_id,1::BIGINT occurrence_count,false known_noise FROM range(%d) r(i)`, n)
	values, fields := filepath.Join(root, "values.parquet"), filepath.Join(root, "fields.parquet")
	started := time.Now()
	if err = writeCountSummaryArtifacts(ctx, db, source, nil, root, values, fields, n, 8192); err != nil {
		var staged interface{ BackgroundStage() string }
		if errors.As(err, &staged) {
			t.Logf("stage=%s", staged.BackgroundStage())
		}
		for cause := err; cause != nil; cause = errors.Unwrap(cause) {
			t.Logf("cause=%v", cause)
		}
		t.Fatal(err)
	}
	artifact, err := inspectCountSummaryArtifact(ctx, db, values, true)
	if err != nil || artifact.Rows != n {
		t.Fatalf("value rows=%d err=%v", artifact.Rows, err)
	}
	if err = verifyCountSummaryFiles(ctx, db, values, fields); err != nil {
		t.Fatal(err)
	}
	var records, memberships, distinct int64
	if err = db.QueryRowContext(ctx, `SELECT keyed_records,memberships,distinct_values FROM read_parquet(?)`, fields).Scan(&records, &memberships, &distinct); err != nil || records != n || memberships != n || distinct != n {
		t.Fatalf("records=%d memberships=%d distinct=%d err=%v", records, memberships, distinct, err)
	}
	t.Logf("COUNT_CAPACITY rows=%d elapsed=%s memory_mib=%d spill_mib=%d exact=true", n, time.Since(started), options.MemoryMiB, options.SpillMiB)
}
