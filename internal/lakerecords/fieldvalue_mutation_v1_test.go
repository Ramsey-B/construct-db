package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestFieldValueFV1MutationModels is the local mutation half of FV1. It proves
// that a replacement/delete batch can be represented by bounded positional
// deletes plus replacement rows without rewriting a collection or resolving a
// growing record-revision history at read time. It also materializes the
// rejected append-only-delta alternative so its head-resolution requirement is
// explicit rather than hidden in an implementation detail.
//
// The real Iceberg/S3 arm separately verifies that DuckDB applies the same v2
// merge-on-read semantics from table metadata. This test deliberately uses
// plain Parquet descriptors so A and B receive identical input and the measured
// bytes are not mixed with catalog traffic.
func TestFieldValueFV1MutationModels(t *testing.T) {
	if os.Getenv("FIELDVALUE_FV1_MUTATION") != "1" {
		t.Skip("set FIELDVALUE_FV1_MUTATION=1 for the finite FV1 mutation experiment")
	}
	const (
		records      = int64(10_000)
		fields       = int64(96)
		changed      = int64(128)
		replaced     = int64(96)
		buckets      = int64(16)
		deltaHistory = int64(64)
	)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	root := t.TempDir()
	db, err := sql.Open("duckdb", filepath.Join(root, "mutation.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	spill := filepath.Join(root, "spill")
	if err = os.Mkdir(spill, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"SET memory_limit='256MB'",
		"SET threads=2",
		"SET preserve_insertion_order=false",
		"SET temp_directory='" + sqlString(spill) + "'",
	} {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	if _, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fv_mutation_base AS
SELECT 'tenant' tenant,'default' namespace,'assets' collection,
       'field_'||lpad(f::VARCHAR,2,'0') field_id,
       'record-'||lpad(r::VARCHAR,6,'0') record_id,1::BIGINT record_revision,
       md5('record-'||r::VARCHAR) content_proof,'table-assets' table_uuid,
       'snapshot-1' source_snapshot,'string' value_type,
       md5('value:'||f::VARCHAR||':'||r::VARCHAR) value_digest,
	       'key-v1' digest_key_id,'' array_field_lineage,
	       '' array_ordinal_lineage,0::INTEGER lineage_depth,1::BIGINT occurrence_count,
       'field-occurrence-v1' extraction_version,
       'typed-equality-v1' normalization_version
FROM range(%d) records(r),range(%d) fields(f)`, records, fields)); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fv_mutation_replacements AS
SELECT 'tenant' tenant,'default' namespace,'assets' collection,
       'field_'||lpad(f::VARCHAR,2,'0') field_id,
       'record-'||lpad(r::VARCHAR,6,'0') record_id,2::BIGINT record_revision,
       md5('replacement-'||r::VARCHAR) content_proof,'table-assets' table_uuid,
       'snapshot-2' source_snapshot,'string' value_type,
       md5('replacement:'||f::VARCHAR||':'||r::VARCHAR) value_digest,
	       'key-v1' digest_key_id,'' array_field_lineage,
	       '' array_ordinal_lineage,0::INTEGER lineage_depth,1::BIGINT occurrence_count,
       'field-occurrence-v1' extraction_version,
       'typed-equality-v1' normalization_version
FROM range(%d) records(r),range(%d) fields(f)`, replaced, fields)); err != nil {
		t.Fatal(err)
	}

	type layout struct {
		name     string
		bucketed bool
		root     string
	}
	layouts := []layout{{name: "A", root: filepath.Join(root, "layout-a")}, {name: "B", bucketed: true, root: filepath.Join(root, "layout-b")}}
	for i := range layouts {
		for _, child := range []string{"base", "deletes", "inserts", "compacted"} {
			if err = os.MkdirAll(filepath.Join(layouts[i].root, child), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		writeMutationLayout(t, ctx, db, layouts[i].root, layouts[i].bucketed, buckets)
		metrics := verifyMutationLayout(t, ctx, db, layouts[i].root, records, fields, changed, replaced)
		t.Logf("FV1_MUTATION layout=%s base_rows=%d base_bytes=%d base_files=%d mutation_delete_rows=%d mutation_insert_rows=%d mutation_bytes=%d mutation_files=%d current_rows=%d current_read=%s compaction_bytes=%d compaction_files=%d compaction=%s full_rewrite_on_mutation=false current_head_join=false",
			layouts[i].name, records*fields, metrics.baseBytes, metrics.baseFiles,
			changed*fields, replaced*fields, metrics.mutationBytes, metrics.mutationFiles,
			metrics.currentRows, metrics.currentRead, metrics.compactionBytes,
			metrics.compactionFiles, metrics.compaction)
	}

	// This is the alternative we do not select. Each immutable change generation
	// adds another record revision, so current state requires grouping/ranking the
	// accumulated history. The result is exact, but the history input grows until
	// a full compaction rewrites the population.
	if _, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fv_delta_history AS
SELECT 'record-'||lpad(r::VARCHAR,6,'0') record_id,
       g+1 revision,f field_number,
       g=%d-1 AND r>=%d deleted,
       md5('history:'||g::VARCHAR||':'||f::VARCHAR||':'||r::VARCHAR) value_digest
FROM range(%d) generations(g),range(%d) records(r),range(%d) fields(f)`, deltaHistory, replaced, deltaHistory, changed, fields)); err != nil {
		t.Fatal(err)
	}
	var historyRows, currentRows int64
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM fv_delta_history`).Scan(&historyRows); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err = db.QueryRowContext(ctx, fmt.Sprintf(`WITH all_versions AS (
 SELECT record_id,record_revision revision,CAST(substr(field_id,7) AS BIGINT) field_number,false deleted,value_digest FROM fv_mutation_base
 UNION ALL SELECT record_id,revision,field_number,deleted,value_digest FROM fv_delta_history
), heads AS (
 SELECT *,max(revision) OVER(PARTITION BY record_id) head_revision FROM all_versions
)
SELECT count(*) FROM heads WHERE revision=head_revision AND NOT deleted`)).Scan(&currentRows); err != nil {
		t.Fatal(err)
	}
	historyRead := time.Since(started)
	wantCurrent := (records - (changed - replaced)) * fields
	if currentRows != wantCurrent || historyRows != deltaHistory*changed*fields {
		t.Fatalf("delta history rows=%d current=%d want=%d", historyRows, currentRows, wantCurrent)
	}
	t.Logf("FV1_MUTATION alternative=immutable-delta generations=%d history_rows=%d rows_examined=%d current_rows=%d current_read=%s current_head_join=true bounded_without_compaction=false selected=false",
		deltaHistory, historyRows, records*fields+historyRows, currentRows, historyRead)
}

type fv1MutationMetrics struct {
	baseBytes, baseFiles, mutationBytes, mutationFiles int64
	currentRows, compactionBytes, compactionFiles      int64
	currentRead, compaction                            time.Duration
}

func writeMutationLayout(t *testing.T, ctx context.Context, db *sql.DB, root string, bucketed bool, buckets int64) {
	t.Helper()
	if !bucketed {
		writeParquet(t, ctx, db, `SELECT * FROM fv_mutation_base ORDER BY field_id,value_digest,record_id`, filepath.Join(root, "base", "collection.parquet"))
		writeParquet(t, ctx, db, `SELECT filename file_path,file_row_number pos FROM read_parquet(?,filename=true,file_row_number=true)
WHERE record_id>='record-000000' AND record_id<'record-000128' ORDER BY file_path,pos`, filepath.Join(root, "deletes", "positions.parquet"), filepath.Join(root, "base", "*.parquet"))
		writeParquet(t, ctx, db, `SELECT * FROM fv_mutation_replacements ORDER BY field_id,value_digest,record_id`, filepath.Join(root, "inserts", "replacements.parquet"))
		return
	}
	for bucket := int64(0); bucket < buckets; bucket++ {
		base := filepath.Join(root, "base", fmt.Sprintf("bucket-%02d.parquet", bucket))
		insert := filepath.Join(root, "inserts", fmt.Sprintf("bucket-%02d.parquet", bucket))
		writeParquet(t, ctx, db, fmt.Sprintf(`SELECT * FROM fv_mutation_base WHERE hash(field_id)%%%d=%d ORDER BY field_id,value_digest,record_id`, buckets, bucket), base)
		writeParquet(t, ctx, db, fmt.Sprintf(`SELECT * FROM fv_mutation_replacements WHERE hash(field_id)%%%d=%d ORDER BY field_id,value_digest,record_id`, buckets, bucket), insert)
	}
	writeParquet(t, ctx, db, `SELECT filename file_path,file_row_number pos FROM read_parquet(?,filename=true,file_row_number=true)
WHERE record_id>='record-000000' AND record_id<'record-000128' ORDER BY file_path,pos`, filepath.Join(root, "deletes", "positions.parquet"), filepath.Join(root, "base", "*.parquet"))
}

func verifyMutationLayout(t *testing.T, ctx context.Context, db *sql.DB, root string, records, fields, changed, replaced int64) fv1MutationMetrics {
	t.Helper()
	basePattern := filepath.Join(root, "base", "*.parquet")
	deletePattern := filepath.Join(root, "deletes", "*.parquet")
	insertPattern := filepath.Join(root, "inserts", "*.parquet")
	current := `SELECT b.* EXCLUDE(filename,file_row_number) FROM read_parquet(?,filename=true,file_row_number=true) b
WHERE NOT EXISTS (SELECT 1 FROM read_parquet(?) d WHERE d.file_path=b.filename AND d.pos=b.file_row_number)
UNION ALL SELECT * FROM read_parquet(?)`
	started := time.Now()
	var out fv1MutationMetrics
	var oldChanged, replacements int64
	if err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE record_revision=1 AND record_id>='record-000000' AND record_id<'record-000128'),count(*) FILTER(WHERE record_revision=2) FROM (`+current+`)`, basePattern, deletePattern, insertPattern).Scan(&out.currentRows, &oldChanged, &replacements); err != nil {
		t.Fatal(err)
	}
	out.currentRead = time.Since(started)
	want := records*fields - changed*fields + replaced*fields
	if out.currentRows != want || oldChanged != 0 || replacements != replaced*fields {
		t.Fatalf("current rows=%d old_changed=%d replacements=%d want=%d", out.currentRows, oldChanged, replacements, want)
	}
	out.baseBytes, out.baseFiles = treeSize(t, filepath.Join(root, "base"))
	deleteBytes, deleteFiles := treeSize(t, filepath.Join(root, "deletes"))
	insertBytes, insertFiles := treeSize(t, filepath.Join(root, "inserts"))
	out.mutationBytes, out.mutationFiles = deleteBytes+insertBytes, deleteFiles+insertFiles
	started = time.Now()
	compacted := filepath.Join(root, "compacted", "current.parquet")
	writeParquet(t, ctx, db, `SELECT * FROM (`+current+`) ORDER BY field_id,value_digest,record_id`, compacted, basePattern, deletePattern, insertPattern)
	out.compaction = time.Since(started)
	out.compactionBytes, out.compactionFiles = treeSize(t, filepath.Join(root, "compacted"))
	var compactedRows int64
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?)`, compacted).Scan(&compactedRows); err != nil || compactedRows != want {
		t.Fatalf("compacted rows=%d want=%d err=%v", compactedRows, want, err)
	}
	if out.mutationBytes >= out.baseBytes {
		t.Fatalf("mutation rewrote population: mutation=%d base=%d", out.mutationBytes, out.baseBytes)
	}
	return out
}

// writeParquet retains parameter binding in source queries. Keeping paths as
// values avoids treating generated test paths as SQL identifiers.
func writeParquet(t *testing.T, ctx context.Context, db *sql.DB, query, path string, args ...any) {
	t.Helper()
	statement := "COPY (" + query + ") TO '" + sqlString(path) + "' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 122880)"
	if _, err := db.ExecContext(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
}
