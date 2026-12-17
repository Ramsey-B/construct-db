package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestProjectionOrderChecksPhysicalKeysAcrossBatches(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		name, second string
		valid        bool
	}{
		{"sorted", "lpad(i::VARCHAR,8,'0')", true},
		{"duplicate-at-batch-boundary", "lpad((CASE WHEN i=4096 THEN 4095 ELSE i END)::VARCHAR,8,'0')", false},
		{"unordered-at-row-group-boundary", "lpad((CASE WHEN i=8192 THEN 8000 ELSE i END)::VARCHAR,8,'0')", false},
		{"null", "CASE WHEN i=4096 THEN NULL ELSE lpad(i::VARCHAR,8,'0') END", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "keys.parquet")
			// File order and comparison-key order intentionally differ.
			_, err := db.Exec(`COPY (SELECT ` + tc.second + ` key_b,'same' key_a FROM range(9000) r(i) ORDER BY i)
TO '` + membershipSQLString(path) + `' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := verifyProjectionOrder(context.Background(), path, []string{"key_a", "key_b"})
			if tc.valid {
				if err != nil || rows != 9000 {
					t.Fatalf("rows=%d err=%v", rows, err)
				}
			} else if !errors.Is(err, ErrEvidence) {
				t.Fatalf("invalid file accepted: rows=%d err=%v", rows, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := verifyProjectionOrder(ctx, "absent", []string{"key"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation not preserved: %v", err)
	}
}

func TestProjectionOrderUsesTupleNotConcatenatedKey(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "keys.parquet")
	_, err = db.Exec(`COPY (SELECT * FROM (VALUES ('a','bc'),('ab','c'),('ab','d'),('z','')) v(a,b) ORDER BY a,b)
TO '` + membershipSQLString(path) + `' (FORMAT PARQUET)`)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := verifyProjectionOrder(context.Background(), path, []string{"a", "b"}); err != nil || rows != 4 {
		t.Fatalf("tuple boundaries lost: rows=%d err=%v", rows, err)
	}
}

func TestProjectionWorkerCountReservesMemoryAndSpill(t *testing.T) {
	for _, tc := range []struct{ memory, spill, threads, units, want int }{
		{2048, 8192, 8, 29, 1}, {2048, 65536, 8, 29, 8}, {512, 16384, 8, 29, 2},
		{2048, 65536, 8, 1, 1}, {512, 512, 4, 16, 1}, {128, 8192, 1, 16, 1},
		{128, 16384, 8, 16, 1}, {127, 8192, 1, 16, 0},
	} {
		got := projectionWorkerCount(MembershipProjectionBuildOptions{MemoryMiB: tc.memory, SpillMiB: tc.spill, Threads: tc.threads}, tc.units)
		if got != tc.want {
			t.Fatalf("%+v: workers=%d", tc, got)
		}
		if got > 0 && (got*(tc.memory/got) > tc.memory || got*(tc.spill/got) > tc.spill) {
			t.Fatal("aggregate budget exceeded")
		}
	}
}
