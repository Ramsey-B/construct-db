package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func partitionedSummaryFixture(t *testing.T) (string, string, CountSummaryPlan) {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "input")
	checkpoint := filepath.Join(root, "checkpoints")
	dir := filepath.Join(root, "plan")
	for _, path := range []string{input, checkpoint, dir} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	var sources []fieldvalue.CountSummarySource
	var units []countSummaryBuildUnit
	for _, name := range []string{"left", "right"} {
		coverage := countSummaryCoverage(name, 3)
		one := countSummaryOccurrence(coverage, "owner", "parent-a", 1, false)
		one.Count = 3
		// Same parent/value repeated across input files is one membership, not
		// two. The second value repeats across records and the same digests and
		// parent IDs appear in both collections, exercising the ownership key.
		writeCountSummaryOccurrences(t, filepath.Join(input, name+"-1.parquet"), []fieldvalue.Occurrence{
			one, countSummaryOccurrence(coverage, "owner", "parent-a", 2, false),
			countSummaryOccurrence(coverage, "state", "parent-a", 9, true),
		})
		writeCountSummaryOccurrences(t, filepath.Join(input, name+"-2.parquet"), []fieldvalue.Occurrence{
			one, countSummaryOccurrence(coverage, "owner", "parent-b", 2, false),
		})
		source := fieldvalue.CountSummarySource{Coverage: coverage,
			Occurrences: fieldvalue.SourceCut{TableUUID: "occ-" + name, Snapshot: "21"}}
		sources = append(sources, source)
		units = append(units, countSummaryBuildUnit{Collection: name, Source: source,
			InputProof: strings.Repeat("a", 64), SourceSQL: `SELECT * FROM read_parquet(?) WHERE collection=?`,
			SourceArgs: []any{filepath.Join(input, "*.parquet"), name}})
	}
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 8192, Threads: 1,
		RowGroupRows: 2048, TempDir: filepath.Join(root, "spill")}
	artifacts, err := buildCountSummaryUnits(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, checkpoint, units, options)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := assembleCountSummaryUnits(ctx, dir, artifacts, sources, strings.Repeat("b", 64), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err = writeCountSummaryManifest(dir, plan); err != nil {
		t.Fatal(err)
	}
	return root, dir, plan
}

func TestCountSummaryPartitionedPlanExactWithoutMerge(t *testing.T) {
	root, dir, manifest := partitionedSummaryFixture(t)
	ctx := context.Background()
	plan, digest, err := LoadCountSummaryPlan(ctx, dir)
	if err != nil || len(digest) != 64 || len(plan.Partitions) != 2 || plan.Version != countSummaryPartitionPlanVersion {
		t.Fatal(plan, digest, err)
	}
	if plan.Values.Path != "" || plan.Fields.Path != "" {
		t.Fatal("V2 pretends to have merged files")
	}
	for _, part := range plan.Partitions {
		checkpoint := countSummaryUnitDir(filepath.Join(root, "checkpoints"), part.Collection)
		before, err := os.Stat(filepath.Join(checkpoint, "values.parquet"))
		if err != nil {
			t.Fatal(err)
		}
		after, err := os.Stat(part.Values.Path)
		if err != nil || !os.SameFile(before, after) {
			t.Fatal("assembly rewrote verified Parquet", err)
		}
	}
	for _, name := range []string{"values.parquet", "fields.parquet"} {
		if _, err = os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatal("tenant merge unexpectedly exists", name, err)
		}
	}
	// Removing this fixture's checkpoints simulates scratch reclamation. The
	// final plan owns its bytes and must not depend on checkpoint paths.
	if err = os.RemoveAll(filepath.Join(root, "checkpoints")); err != nil {
		t.Fatal(err)
	}
	if _, _, err = LoadCountSummaryPlan(ctx, dir); err != nil {
		t.Fatal("plan depended on checkpoint directory", err)
	}
	monolithic, err := BuildCountSummaryPlan(ctx, filepath.Join(root, "input", "*.parquet"),
		filepath.Join(root, "oracle"), manifest.Sources, MembershipProjectionBuildOptions{
			MemoryMiB: 256, SpillMiB: 8192, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(root, "oracle-spill")})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	values, fields := plan.Artifacts()
	for i, artifacts := range [][]CountSummaryArtifact{values, fields} {
		paths := make([]string, len(artifacts))
		for j, file := range artifacts {
			paths[j] = file.Path
		}
		oracle := monolithic.Values.Path
		if i == 1 {
			oracle = monolithic.Fields.Path
		}
		var differences int64
		query := `WITH actual AS (SELECT * FROM read_parquet(` + countSummaryPathList(paths) + `)),
expected AS (SELECT * FROM read_parquet(?)) SELECT count(*) FROM (
(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL
(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual))`
		if err = db.QueryRowContext(ctx, query, oracle).Scan(&differences); err != nil || differences != 0 {
			t.Fatal("partitioned and monolithic differ", i, differences, err)
		}
	}
	var memberships, occurrences, keyed, maximum int64
	if err = db.QueryRowContext(ctx, `SELECT memberships,occurrences,keyed_records,max_values_per_record
FROM read_parquet(?) WHERE field_id='owner'`, plan.Partitions[0].Fields.Path).
		Scan(&memberships, &occurrences, &keyed, &maximum); err != nil || memberships != 3 || occurrences != 8 || keyed != 2 || maximum != 2 {
		t.Fatalf("independent count oracle: memberships=%d occurrences=%d keyed=%d maximum=%d err=%v", memberships, occurrences, keyed, maximum, err)
	}
}

func TestCountSummaryPartitionManifestRejectsIncompleteOrAmbiguousOwnership(t *testing.T) {
	_, dir, plan := partitionedSummaryFixture(t)
	original, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*CountSummaryPlan){
		"missing":        func(p *CountSummaryPlan) { p.Partitions = p.Partitions[:1] },
		"duplicate":      func(p *CountSummaryPlan) { p.Partitions[1] = p.Partitions[0] },
		"unknown_owner":  func(p *CountSummaryPlan) { p.Partitions[0].Collection = "other" },
		"unordered":      func(p *CountSummaryPlan) { p.Partitions[0], p.Partitions[1] = p.Partitions[1], p.Partitions[0] },
		"path_escape":    func(p *CountSummaryPlan) { p.Partitions[0].Values.Path = "../values.parquet" },
		"bad_checksum":   func(p *CountSummaryPlan) { p.Partitions[0].Values.SHA256 = strings.Repeat("f", 64) },
		"wrong_rows":     func(p *CountSummaryPlan) { p.Partitions[0].Values.Rows++ },
		"mixed_versions": func(p *CountSummaryPlan) { p.Values = p.Partitions[0].Values },
		"wrong_source":   func(p *CountSummaryPlan) { p.Sources[0].Occurrences.Snapshot = "22" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			var changed CountSummaryPlan
			if err := json.Unmarshal(original, &changed); err != nil {
				t.Fatal(err)
			}
			mutate(&changed)
			if err := writeCountSummaryManifest(dir, changed); err != nil {
				t.Fatal(err)
			}
			if _, _, err := LoadCountSummaryPlan(context.Background(), dir); err == nil {
				t.Fatal("invalid manifest accepted")
			}
		})
	}
}

func TestCountSummaryPartitionRejectsRelabeledRows(t *testing.T) {
	_, dir, plan := partitionedSummaryFixture(t)
	// Relabel one collection's valid bytes as the other, including matching
	// checksums. Header-only validation would accept this and double count it.
	for _, values := range []bool{true, false} {
		from, to := &plan.Partitions[0].Fields, &plan.Partitions[1].Fields
		if values {
			from, to = &plan.Partitions[0].Values, &plan.Partitions[1].Values
		}
		path := to.Path
		if err := os.Remove(filepath.Join(dir, path)); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(dir, from.Path), filepath.Join(dir, path)); err != nil {
			t.Fatal(err)
		}
		*to = *from
		to.Path = path
	}
	if err := writeCountSummaryManifest(dir, plan); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadCountSummaryPlan(context.Background(), dir); !errors.Is(err, ErrEvidence) {
		t.Fatal("valid bytes owned by wrong collection accepted", err)
	}
}

func TestCountSummaryPartitionTotalsRejectOverflow(t *testing.T) {
	_, _, plan := partitionedSummaryFixture(t)
	plan.Partitions[0].Values.Rows = math.MaxInt64
	if _, _, err := plan.RowCounts(); !errors.Is(err, ErrEvidence) {
		t.Fatal("overflow accepted", err)
	}
}

func TestCountSummaryPartitionAssemblyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := linkCountSummaryFile(ctx, "absent", filepath.Join(t.TempDir(), "no-output")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCountSummaryCrossFileVerificationRejectsMissingSide(t *testing.T) {
	_, dir, plan := partitionedSummaryFixture(t)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	values := filepath.Join(dir, plan.Partitions[0].Values.Path)
	fields := filepath.Join(dir, plan.Partitions[0].Fields.Path)
	for _, side := range []string{"values", "fields"} {
		t.Run(side, func(t *testing.T) {
			input := values
			if side == "fields" {
				input = fields
			}
			partial := filepath.Join(t.TempDir(), "partial.parquet")
			if _, err := db.Exec(`COPY (SELECT * FROM read_parquet(?) WHERE field_id<>'state') TO '`+
				membershipSQLString(partial)+`' (FORMAT PARQUET)`, input); err != nil {
				t.Fatal(err)
			}
			left, right := values, fields
			if side == "values" {
				left = partial
			} else {
				right = partial
			}
			if err := verifyCountSummaryFiles(context.Background(), db, left, right); err == nil {
				t.Fatal("missing side was hidden by SQL NULL comparisons")
			}
		})
	}
}

func TestCountSummarySnapshotBuilderPartitionedHandoff(t *testing.T) {
	root, _, fixture := partitionedSummaryFixture(t)
	ctx := context.Background()
	snapshot := TableSnapshot{TableUUID: "11111111-1111-1111-1111-111111111111", SnapshotID: 21,
		MetadataLocation: "s3://fixture/occurrences/metadata/current.metadata.json"}
	for i := range fixture.Sources {
		fixture.Sources[i].Occurrences = fieldvalue.SourceCut{TableUUID: snapshot.TableUUID, Snapshot: "21"}
	}
	// A table macro stands in only for snapshot I/O; the production input
	// validation, unit builder, assembly and loader all run unmodified.
	open := func(ctx context.Context) (*sql.DB, error) {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		_, err = db.ExecContext(ctx, `CREATE MACRO iceberg_scan(metadata, snapshot_from_id:=0) AS TABLE
SELECT * FROM read_parquet('`+membershipSQLString(filepath.Join(root, "input", "*.parquet"))+`')`)
		if err != nil {
			db.Close()
		}
		return db, err
	}
	store := &memoryCountCheckpoint{objects: map[string]map[string][]byte{}}
	options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1,
		RowGroupRows: 2048, TempDir: filepath.Join(root, "snapshot-spill"), CountSummaryCheckpoints: store}
	destination := filepath.Join(root, "snapshot-plan")
	plan, err := BuildCountSummaryPlanFromSnapshots(ctx, open,
		[]CountSummaryInputCut{{Snapshot: snapshot, Collections: []string{"right", "left"}}},
		destination, fixture.Sources, options)
	if err != nil || len(plan.Partitions) != 2 || len(store.objects) != 2 {
		t.Fatal("snapshot handoff", plan, err)
	}
	if _, _, err = LoadCountSummaryPlan(ctx, destination); err != nil {
		t.Fatal("snapshot plan load", err)
	}
}
