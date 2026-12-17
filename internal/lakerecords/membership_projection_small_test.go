package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func TestSmallMembershipSourcesRequiresBoundSnapshotPopulation(t *testing.T) {
	cut := func(id, boundID, count int64) MembershipProjectionInputCut {
		return MembershipProjectionInputCut{Snapshot: TableSnapshot{SnapshotID: id, recordCountSnapshot: boundID, recordCountUpperBound: count}}
	}
	for _, tc := range []struct {
		name string
		cuts []MembershipProjectionInputCut
		want bool
	}{
		{"none", nil, false}, {"empty", []MembershipProjectionInputCut{cut(1, 1, 0)}, true},
		{"boundary", []MembershipProjectionInputCut{cut(1, 1, 32768), cut(2, 2, 32768)}, true},
		{"aggregate too large", []MembershipProjectionInputCut{cut(1, 1, 32768), cut(2, 2, 32769)}, false},
		{"unknown", []MembershipProjectionInputCut{cut(1, 0, 0)}, false},
		{"rebound older cut", []MembershipProjectionInputCut{cut(1, 2, 1)}, false},
		{"invalid", []MembershipProjectionInputCut{cut(1, 1, -1)}, false},
		{"overflow", []MembershipProjectionInputCut{cut(1, 1, 1), cut(2, 2, math.MaxInt64)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := smallMembershipSources(tc.cuts); got != tc.want {
				t.Fatal(got, tc.want)
			}
		})
	}
}

// Both production builders consume the same scoped input and must publish the
// same exact distinct rows. Small mode includes all sixteen digest prefixes in
// one artifact; unknown bounds prove selected-source exhaustion first. Retrying a
// completed plan must not scan a mutable/new source or overwrite that plan.
func TestMembershipSmallAndRangePlansAgree(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	input := filepath.Join(dir, "postings.parquet")
	db := stageTestDB(t)
	_, err := db.Exec(`COPY (SELECT CASE WHEN i%4=3 THEN 'other' ELSE 'tenant' END tenant,'ns' namespace,
CASE WHEN i%4=2 THEN 'unselected' ELSE 'docs' END collection,'field-'||(i%3)::VARCHAR field_id,
'string' value_type,md5((i%1000)::VARCHAR)||md5((i%1000)::VARCHAR) value_digest,'key' digest_key_id
FROM range(12000) r(i)) TO ` + bulkSQLLiteral(input) + ` (FORMAT PARQUET,ROW_GROUP_SIZE 2048)`)
	if err != nil {
		t.Fatal(err)
	}
	sources := []fieldvalue.MembershipSource{{Coverage: fieldvalue.Coverage{
		Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: "ns", Collection: "docs"}, Source: fieldvalue.SourceCut{TableUUID: "raw", Snapshot: "10"},
		Status: "complete", ExpectedRecords: 1000, IndexedRecords: 1000, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"},
		Postings: fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "20"}}}
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		t.Fatal(err)
	}
	open := func(context.Context) (*sql.DB, error) {
		c, e := sql.Open("duckdb", "")
		if e != nil {
			return nil, e
		}
		_, e = c.Exec(`CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE SELECT * FROM read_parquet(` + bulkSQLLiteral(input) + `)`)
		if e != nil {
			c.Close()
			return nil, e
		}
		return c, nil
	}
	for _, bound := range []int64{12000, 0, 1000000} {
		name := fmt.Sprint(bound)
		s := TableSnapshot{TableUUID: "11111111-1111-1111-1111-111111111111", SnapshotID: 20, MetadataLocation: "s3://fixture/v1.metadata.json"}
		if bound > 0 {
			s.recordCountSnapshot = 20
			s.recordCountUpperBound = bound
		}
		inputs := []MembershipProjectionInputCut{{Table: "postings", Snapshot: s, Collections: []string{"docs"}}}
		planDir := filepath.Join(dir, "plan-"+name)
		options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(dir, "spill-"+name), CheckpointDir: filepath.Join(dir, "checkpoints-"+name)}
		plan, _, e := BuildMembershipProjectionPlanFromSnapshots(ctx, open, inputs, planDir, sources, "g_"+proof, options)
		if e != nil {
			t.Fatal(name, e)
		}
		if _, e := os.Stat(filepath.Join(planDir, "selected-source.parquet")); !os.IsNotExist(e) {
			t.Fatal("temporary source retained in completed plan", e)
		}
		wantObjects := 1
		if plan.Objects != wantObjects || plan.Rows != 1500 {
			t.Fatal(name, plan.Objects, plan.Rows)
		}
		paths := make([]string, len(plan.Artifacts))
		for i, a := range plan.Artifacts {
			paths[i] = a.Path
		}
		var differences int
		e = db.QueryRow(`WITH expected AS (SELECT DISTINCT * FROM read_parquet(?) WHERE tenant='tenant' AND collection='docs'), actual AS (SELECT * FROM read_parquet(?,hive_partitioning=false))
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual))+(SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`, input, paths).Scan(&differences)
		if e != nil || differences != 0 {
			t.Fatal(name, differences, e)
		}
		if reused, e := loadExistingMembershipProjectionPlan(ctx, planDir, proof); e != nil || !reused {
			t.Fatal(name, reused, e)
		}
		if _, _, e = BuildMembershipProjectionPlanFromSnapshots(ctx, open, inputs, planDir, sources, "g_"+proof, options); e == nil {
			t.Fatal("overwrote complete plan")
		}
	}
	options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(dir, "empty-spill")}
	empty, err := buildMembershipProjectionSmall(ctx, open, "SELECT * FROM read_parquet(?) WHERE false", []any{input}, filepath.Join(dir, "empty"), options)
	if err != nil || len(empty) != 1 || empty[0].Rows != 0 {
		t.Fatal("empty source lost", empty, err)
	}
	// Failure must leave no publishable output, including an apparent empty plan.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	out := filepath.Join(dir, "cancelled")
	_, err = buildMembershipProjectionSmall(canceled, open, "SELECT * FROM missing", nil, out, MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(dir, "cancel-spill")})
	if err == nil {
		t.Fatal("cancellation succeeded")
	}
	if _, err = os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("published failure", err)
	}
}

// The last row carries a new membership. The bounded prefix must not become
// deletion/discovery authority when the selected source exceeds the threshold.
func TestMembershipProbeOverflowNeverPublishesPrefix(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func(context.Context) (*sql.DB, error) {
		db, e := sql.Open("duckdb", "")
		if e != nil {
			return nil, e
		}
		_, e = db.Exec(fmt.Sprintf(`CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE
SELECT 'tenant' tenant,'ns' namespace,'docs' collection,'field' field_id,'string' value_type,
CASE WHEN i=%d THEN repeat('b',64) ELSE repeat('a',64) END value_digest,'key' digest_key_id FROM range(%d) r(i)`, smallMembershipSourceRows, smallMembershipSourceRows+1))
		if e != nil {
			db.Close()
			return nil, e
		}
		return db, nil
	}
	sources := []fieldvalue.MembershipSource{{Coverage: fieldvalue.Coverage{
		Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: "ns", Collection: "docs"}, Source: fieldvalue.SourceCut{TableUUID: "raw", Snapshot: "10"},
		Status: "complete", ExpectedRecords: smallMembershipSourceRows + 1, IndexedRecords: smallMembershipSourceRows + 1, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"},
		Postings: fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "20"}}}
	proof, e := fieldvalue.MembershipSourceProof(sources)
	if e != nil {
		t.Fatal(e)
	}
	inputs := []MembershipProjectionInputCut{{Table: "postings", Snapshot: TableSnapshot{TableUUID: sources[0].Postings.TableUUID, SnapshotID: 20, MetadataLocation: "s3://fixture/v1.metadata.json"}, Collections: []string{"docs"}}}
	options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(dir, "spill"), CheckpointDir: filepath.Join(dir, "checkpoints")}
	plan, _, e := BuildMembershipProjectionPlanFromSnapshots(ctx, open, inputs, filepath.Join(dir, "plan"), sources, "g_"+proof, options)
	if e != nil || plan.Objects != 2 || plan.Rows != 2 {
		t.Fatal("overflow lost the tail membership", plan.Objects, plan.Rows, e)
	}
}

func TestMembershipProbeExhaustionBoundary(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func(context.Context) (*sql.DB, error) { return sql.Open("duckdb", "") }
	for _, n := range []int64{0, smallMembershipSourceRows, smallMembershipSourceRows + 1} {
		path := filepath.Join(dir, fmt.Sprintf("%d.parquet", n))
		options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(dir, "spill")}
		small, e := spoolSmallMembershipSource(ctx, open, "SELECT i FROM range(?) r(i)", []any{n}, path, options)
		if e != nil || small != (n <= smallMembershipSourceRows) {
			t.Fatal(n, small, e)
		}
	}
}
