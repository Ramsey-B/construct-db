package lakerecords

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func TestEmptyMembershipProjectionPublishesVerifiedPlan(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "postings.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`COPY (SELECT ''::VARCHAR tenant,''::VARCHAR namespace,''::VARCHAR collection,
''::VARCHAR field_id,''::VARCHAR value_type,''::VARCHAR value_digest,''::VARCHAR digest_key_id WHERE false)
TO '` + membershipSQLString(input) + `' (FORMAT PARQUET)`); err != nil {
		t.Fatal(err)
	}
	options := MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(root, "spill")}
	sources := []fieldvalue.MembershipSource{{
		Coverage: fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: "default", Collection: "docs"},
			Source: fieldvalue.SourceCut{TableUUID: "source-uuid", Snapshot: "11"}, Status: "complete",
			Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1"},
		Postings: fieldvalue.SourceCut{TableUUID: "posting-uuid", Snapshot: "21"},
	}}
	artifact, err := BuildMembershipProjection(ctx, input, filepath.Join(root, "single.parquet"), options)
	if err != nil || artifact.Rows != 0 || artifact.RowGroups != 0 || artifact.SHA256 == "" {
		t.Fatal("empty single artifact", artifact, err)
	}
	for _, parallel := range []bool{false, true} {
		t.Run(map[bool]string{false: "serial", true: "parallel_checkpoint_recovery"}[parallel], func(t *testing.T) {
			dir := t.TempDir()
			destination := filepath.Join(dir, "plan")
			var plan MembershipProjectionPlan
			var digest string
			if !parallel {
				plan, digest, err = BuildMembershipProjectionPlan(ctx, input, destination, sources, "empty-1", options)
			} else {
				configured := options
				configured.CheckpointDir = filepath.Join(dir, "checkpoint")
				open := func(context.Context) (*sql.DB, error) { return sql.Open("duckdb", "") }
				// Recovery must retain a proven empty result, not turn it into
				// absent work or reintroduce the previous nonempty generation.
				for _, attempt := range []string{"first", "retry"} {
					private := filepath.Join(dir, attempt)
					if err = os.Mkdir(private, 0o700); err != nil {
						t.Fatal(err)
					}
					artifacts, buildErr := buildMembershipProjectionSetParallel(ctx, open, "SELECT * FROM read_parquet(?)", []any{input}, filepath.Join(private, "objects"), configured)
					if buildErr != nil {
						t.Fatal(buildErr)
					}
					if attempt == "retry" {
						proof, count, proofErr := membershipProjectionInputProof(input)
						if proofErr != nil {
							t.Fatal(proofErr)
						}
						plan, digest, err = finalizeMembershipProjectionPlan(private, destination, sources, "empty-1", proof, count, options.RowGroupRows, artifacts)
					}
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			loaded, gotDigest, loadErr := LoadMembershipProjectionPlan(ctx, destination)
			if loadErr != nil || loaded.Rows != 0 || loaded.Objects != 1 || gotDigest != digest || loaded.SourceProof != plan.SourceProof {
				t.Fatal("empty plan failed strict reload", loaded, loadErr)
			}
			var count int64
			if err = db.QueryRow(`SELECT count(*) FROM read_parquet(?)`, loaded.Artifacts[0].Path).Scan(&count); err != nil || count != 0 {
				t.Fatal("empty physical rows", count, err)
			}
			if _, err = validMembershipArtifacts(append(loaded.Artifacts, loaded.Artifacts[0])); err == nil {
				t.Fatal("multiple empty artifacts accepted")
			}
			loaded.Artifacts[0].Lower = strings.Repeat("a", 64)
			if _, err = validMembershipArtifacts(loaded.Artifacts); err == nil {
				t.Fatal("empty artifact with fabricated bounds accepted")
			}
		})
	}
	// A failed source scan must never publish an empty success.
	_, _, err = BuildMembershipProjectionPlan(ctx, filepath.Join(root, "missing.parquet"), filepath.Join(root, "missing-plan"), sources, "empty-2", options)
	if err == nil {
		t.Fatal("missing input accepted as empty")
	}
}

func TestBuildMembershipProjectionExactDistinctAndAtomic(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "postings.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`COPY (
 SELECT 'tenant' tenant,'default' namespace,
  CASE WHEN i%3=0 THEN 'users' ELSE 'devices' END collection,
  CASE WHEN i%3=0 THEN 'id' ELSE 'owner' END field_id,
  'string' value_type,md5((i%10000)::VARCHAR) || md5((i%10000)::VARCHAR) value_digest,'key-1' digest_key_id,
  'record-' || i::VARCHAR record_id,i::BIGINT record_revision
 FROM range(40000) rows(i)
) TO '` + membershipSQLString(input) + `' (FORMAT PARQUET,ROW_GROUP_SIZE 2048)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()

	destination := filepath.Join(root, "membership.parquet")
	artifact, err := BuildMembershipProjection(ctx, input, destination, MembershipProjectionBuildOptions{
		MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(root, "spill"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Rows != 20000 || artifact.RowGroups < 2 || artifact.SHA256 == "" || artifact.Lower == "" || artifact.Upper == "" {
		t.Fatalf("unexpected membership artifact: %+v", artifact)
	}
	verify, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer verify.Close()
	var rows, distinctRows, recordColumns int64
	if err = verify.QueryRow(`SELECT count(*)::BIGINT,count(DISTINCT (tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id))::BIGINT FROM read_parquet(?)`, destination).Scan(&rows, &distinctRows); err != nil {
		t.Fatal(err)
	}
	if err = verify.QueryRow(`SELECT count(*)::BIGINT FROM (DESCRIBE SELECT * FROM read_parquet(?)) WHERE column_name IN ('record_id','record_revision','occurrence_count')`, destination).Scan(&recordColumns); err != nil {
		t.Fatal(err)
	}
	if rows != artifact.Rows || distinctRows != rows || recordColumns != 0 {
		t.Fatalf("projection is not exact and compact: rows=%d distinct=%d record_columns=%d", rows, distinctRows, recordColumns)
	}
	if _, err = BuildMembershipProjection(ctx, input, destination, MembershipProjectionBuildOptions{TempDir: filepath.Join(root, "spill")}); err == nil {
		t.Fatal("existing published destination was overwritten")
	}
}

func TestMembershipProjectionPlanBindsSourcesAndRejectsArtifactTampering(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "postings.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`COPY (
 SELECT 'tenant' tenant,'default' namespace,'devices' collection,'owner' field_id,
 'string' value_type,md5(i::VARCHAR) || md5(i::VARCHAR) value_digest,
 'key-1' digest_key_id,'record-' || i::VARCHAR record_id,i::BIGINT record_revision
 FROM range(1000) rows(i)
) TO '` + membershipSQLString(input) + `' (FORMAT PARQUET,ROW_GROUP_SIZE 2048)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	sources := []fieldvalue.MembershipSource{{
		Coverage: fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: "default", Collection: "devices"},
			Source: fieldvalue.SourceCut{TableUUID: "source-uuid", Snapshot: "11"}, Status: "complete",
			ExpectedRecords: 1000, IndexedRecords: 1000, Extraction: fieldvalue.ExtractionVersion,
			Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1"},
		Postings: fieldvalue.SourceCut{TableUUID: "posting-uuid", Snapshot: "21"},
	}}
	destination := filepath.Join(root, "plan")
	plan, digest, err := BuildMembershipProjectionPlan(ctx, input, destination, sources, "generation-1",
		MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(root, "spill")})
	if err != nil {
		t.Fatal(err)
	}
	loaded, loadedDigest, err := LoadMembershipProjectionPlan(ctx, destination)
	if err != nil || loaded.SourceProof != plan.SourceProof || loaded.InputProof != plan.InputProof || loadedDigest != digest || loaded.Rows != 1000 {
		t.Fatalf("plan did not survive strict reload: loaded=%+v digest=%q err=%v", loaded, loadedDigest, err)
	}
	artifact := loaded.Artifacts[0].Path
	bytes, err := os.ReadFile(artifact)
	if err != nil {
		t.Fatal(err)
	}
	bytes[len(bytes)/2] ^= 0xff
	if err = os.WriteFile(artifact, bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = LoadMembershipProjectionPlan(ctx, destination); err == nil {
		t.Fatal("tampered membership projection artifact was accepted")
	}
}

func TestCompletedMembershipProjectionPlanSurvivesCancelledReload(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "postings.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`COPY (
 SELECT 'tenant' tenant,'default' namespace,'devices' collection,'owner' field_id,
 'string' value_type,md5(i::VARCHAR) || md5(i::VARCHAR) value_digest,
 'key-1' digest_key_id,'record-' || i::VARCHAR record_id,i::BIGINT record_revision
 FROM range(1000) rows(i)
) TO '` + membershipSQLString(input) + `' (FORMAT PARQUET,ROW_GROUP_SIZE 2048)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	sources := []fieldvalue.MembershipSource{{
		Coverage: fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: "tenant", Namespace: "default", Collection: "devices"},
			Source: fieldvalue.SourceCut{TableUUID: "source-uuid", Snapshot: "11"}, Status: "complete",
			ExpectedRecords: 1000, IndexedRecords: 1000, Extraction: fieldvalue.ExtractionVersion,
			Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1"},
		Postings: fieldvalue.SourceCut{TableUUID: "posting-uuid", Snapshot: "21"},
	}}
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		t.Fatal(err)
	}
	planDir := filepath.Join(root, "plan")
	if _, _, err = BuildMembershipProjectionPlan(ctx, input, planDir, sources, "g_"+proof,
		MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: filepath.Join(root, "spill")}); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if reused, loadErr := loadExistingMembershipProjectionPlan(cancelled, planDir, proof); loadErr == nil || reused {
		t.Fatalf("cancelled reload unexpectedly succeeded: reused=%t err=%v", reused, loadErr)
	}
	if _, statErr := os.Stat(filepath.Join(planDir, "manifest.json")); statErr != nil {
		t.Fatalf("completed recovery plan was removed after cancellation: %v", statErr)
	}
	if reused, loadErr := loadExistingMembershipProjectionPlan(ctx, planDir, proof); loadErr != nil || !reused {
		t.Fatalf("preserved recovery plan did not reload: reused=%t err=%v", reused, loadErr)
	}
}

func TestBuildMembershipProjectionSetUsesBoundedDisjointDigestRanges(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "postings.parquet")
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`COPY (
 SELECT 'tenant' tenant,'default' namespace,'devices' collection,'owner' field_id,
 'string' value_type,md5((i%20000)::VARCHAR) || md5((i%20000)::VARCHAR) value_digest,
 'key-1' digest_key_id,'record-' || i::VARCHAR record_id,i::BIGINT record_revision
 FROM range(40000) rows(i)
) TO '` + membershipSQLString(input) + `' (FORMAT PARQUET,ROW_GROUP_SIZE 2048)`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	destination := filepath.Join(root, "membership-set")
	artifacts, err := BuildMembershipProjectionSet(ctx, input, destination, MembershipProjectionBuildOptions{
		MemoryMiB: 128, SpillMiB: 256, Threads: 2, RowGroupRows: 2048, TempDir: filepath.Join(root, "spill"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(artifacts) != 16 {
		t.Fatalf("got %d digest range objects, want 16", len(artifacts))
	}
	var rows int64
	var previous string
	for _, artifact := range artifacts {
		if previous != "" && previous >= artifact.Lower {
			t.Fatalf("overlapping output ranges: %q >= %q", previous, artifact.Lower)
		}
		rows += artifact.Rows
		previous = artifact.Upper
	}
	if rows != 20000 {
		t.Fatalf("projection set rows=%d want=20000", rows)
	}
	verify, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer verify.Close()
	var total, distinct int64
	if err = verify.QueryRow(`SELECT count(*)::BIGINT,
count(DISTINCT (tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id))::BIGINT
FROM read_parquet(?)`, filepath.Join(destination, "*", "*.parquet")).Scan(&total, &distinct); err != nil {
		t.Fatal(err)
	}
	if total != rows || distinct != rows {
		t.Fatalf("multi-object projection changed membership: total=%d distinct=%d", total, distinct)
	}
	parallelDestination := filepath.Join(root, "membership-set-parallel")
	parallel, err := buildMembershipProjectionSetParallel(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, `SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id FROM read_parquet(?)`,
		[]any{input}, parallelDestination, MembershipProjectionBuildOptions{
			MemoryMiB: 512, SpillMiB: 512, Threads: 4, RowGroupRows: 2048, TempDir: filepath.Join(root, "parallel-spill"),
		})
	if err != nil || len(parallel) != 16 {
		t.Fatal("parallel bounded membership set", len(parallel), err)
	}
	var parallelRows int64
	for _, artifact := range parallel {
		parallelRows += artifact.Rows
	}
	if parallelRows != rows {
		t.Fatalf("parallel membership rows=%d want=%d", parallelRows, rows)
	}
	checkpoint := filepath.Join(root, "range-checkpoints")
	checkpointDestination := filepath.Join(root, "membership-set-checkpointed")
	checkpointed, err := buildMembershipProjectionSetParallel(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, `SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id FROM read_parquet(?)`,
		[]any{input}, checkpointDestination, MembershipProjectionBuildOptions{
			MemoryMiB: 512, SpillMiB: 512, Threads: 4, RowGroupRows: 2048,
			TempDir: filepath.Join(root, "checkpoint-spill"), CheckpointDir: checkpoint,
		})
	if err != nil || len(checkpointed) != 16 {
		t.Fatal("checkpointed membership set", len(checkpointed), err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	canceledDB, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	completedPath := filepath.Join(checkpoint, "digest_prefix=0", "membership.parquet")
	if _, err = loadOrBuildMembershipProjectionRange(canceled, canceledDB,
		`SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id FROM read_parquet(?)`,
		[]any{input}, checkpoint, MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1,
			RowGroupRows: 2048, TempDir: filepath.Join(root, "canceled-spill")}, 0, true); err == nil {
		t.Fatal("canceled completed-range verification unexpectedly succeeded")
	}
	if closeErr := canceledDB.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if info, statErr := os.Stat(completedPath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatalf("cancellation deleted completed range: info=%v err=%v", info, statErr)
	}
	// A canceled COPY leaves a private range directory and .partial file but no
	// completed artifact/checkpoint. Restart must discard only that incomplete
	// range and rebuild it while reusing the other fifteen.
	interrupted := filepath.Join(checkpoint, "digest_prefix=f")
	if err = os.RemoveAll(interrupted); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(interrupted, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(interrupted, "membership.parquet.partial"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	checkpointed, err = buildMembershipProjectionSetParallel(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, `SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id FROM read_parquet(?)`,
		[]any{input}, filepath.Join(root, "membership-set-interrupted-resume"), MembershipProjectionBuildOptions{
			MemoryMiB: 512, SpillMiB: 512, Threads: 4, RowGroupRows: 2048,
			TempDir: filepath.Join(root, "interrupted-spill"), CheckpointDir: checkpoint,
		})
	if err != nil || len(checkpointed) != 16 {
		t.Fatal("interrupted range resume", len(checkpointed), err)
	}
	// A second destination can be assembled solely from validated completed
	// ranges. Invalid SQL proves the source is not touched on a complete resume.
	resumed, err := buildMembershipProjectionSetParallel(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, `SELECT definitely_missing FROM no_such_membership_source`, nil,
		filepath.Join(root, "membership-set-resumed"), MembershipProjectionBuildOptions{
			MemoryMiB: 512, SpillMiB: 512, Threads: 4, RowGroupRows: 2048,
			TempDir: filepath.Join(root, "resume-spill"), CheckpointDir: checkpoint,
		})
	if err != nil || len(resumed) != 16 {
		t.Fatal("resumed membership set", len(resumed), err)
	}
	for index := range checkpointed {
		if checkpointed[index].SHA256 != resumed[index].SHA256 || checkpointed[index].Rows != resumed[index].Rows {
			t.Fatalf("resumed range %d changed: first=%+v second=%+v", index, checkpointed[index], resumed[index])
		}
	}
	corruptPath := filepath.Join(checkpoint, "digest_prefix=0", "membership.parquet")
	wire, err := os.ReadFile(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	wire[len(wire)/2] ^= 0xff
	if err = os.WriteFile(corruptPath, wire, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = buildMembershipProjectionSetParallel(ctx, func(context.Context) (*sql.DB, error) {
		return sql.Open("duckdb", "")
	}, `SELECT definitely_missing FROM no_such_membership_source`, nil,
		filepath.Join(root, "membership-set-corrupt"), MembershipProjectionBuildOptions{
			MemoryMiB: 512, SpillMiB: 512, Threads: 4, RowGroupRows: 2048,
			TempDir: filepath.Join(root, "corrupt-spill"), CheckpointDir: checkpoint,
		}); err == nil {
		t.Fatal("corrupt completed range was reused without rebuilding from source")
	}
}

func TestBindMembershipCheckpointRejectsChangedSource(t *testing.T) {
	root := t.TempDir()
	first := strings.Repeat("a", 64)
	if err := bindMembershipCheckpoint(root, first); err != nil {
		t.Fatal(err)
	}
	if err := bindMembershipCheckpoint(root, first); err != nil {
		t.Fatal("same source proof was not reusable", err)
	}
	if err := bindMembershipCheckpoint(root, strings.Repeat("b", 64)); err == nil {
		t.Fatal("changed source proof reused checkpoint")
	}
}
