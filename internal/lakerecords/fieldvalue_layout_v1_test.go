package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestFieldValueFV1Layouts is the opt-in local half of FV1. It compares two
// physical organizations under identical generated populations and resources.
// It is deliberately excluded from ordinary root tests because the 10-million-ID
// arm writes multiple large Parquet copies. Real-S3 request behavior is a separate
// follow-up after this test selects a credible local contender.
func TestFieldValueFV1Layouts(t *testing.T) {
	if os.Getenv("FIELDVALUE_FV1") != "1" {
		t.Skip("set FIELDVALUE_FV1=1 for the finite FV1 physical-layout experiment")
	}
	const (
		targetRecords  = int64(10_000_000)
		referenceRows  = int64(1_000)
		wideRecords    = int64(5_000)
		wideFields     = int64(96)
		arrayRecords   = int64(20_000)
		buckets        = int64(16)
		postingBuckets = int64(32)
	)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	root := t.TempDir()
	db, err := sql.Open("duckdb", filepath.Join(root, "fv1.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	temp := filepath.Join(root, "spill")
	if err = os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"SET memory_limit='256MB'",
		"SET threads=2",
		"SET preserve_insertion_order=false",
		"SET temp_directory='" + sqlString(temp) + "'",
	} {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	started := time.Now()
	create := fmt.Sprintf(`CREATE TABLE fv_input AS
SELECT 'tenant' tenant,'default' namespace,'target' collection,'opaque_target_key' field_id,
       'target-'||i::VARCHAR record_id,1::BIGINT record_revision,md5('target-'||i::VARCHAR) content_proof,
       'table-target' table_uuid,'snapshot-1' source_snapshot,'string' value_type,
	       md5('id:'||i::VARCHAR) value_digest,'key-v1' digest_key_id,
	       '' array_field_lineage,'' array_ordinal_lineage,0::INTEGER lineage_depth,1::BIGINT occurrence_count,
       'field-occurrence-v1' extraction_version,'typed-equality-v1' normalization_version
FROM range(%d) t(i)
UNION ALL
SELECT 'tenant','default','reference','owner_reference','reference-'||i::VARCHAR,1,md5('reference-'||i::VARCHAR),
	       'table-reference','snapshot-1','string',md5('id:'||i::VARCHAR),'key-v1','','',0,1,
       'field-occurrence-v1','typed-equality-v1'
FROM range(%d) t(i)
UNION ALL
SELECT 'tenant','default','wide','wide_'||lpad(f::VARCHAR,3,'0'),'wide-'||r::VARCHAR,1,md5('wide-'||r::VARCHAR),
	       'table-wide','snapshot-1','string',md5('wide:'||f::VARCHAR||':'||r::VARCHAR),'key-v1','','',0,1,
       'field-occurrence-v1','typed-equality-v1'
FROM range(%d) records(r), range(%d) fields(f)
UNION ALL
SELECT 'tenant','default','arrays','member_key','array-'||r::VARCHAR,1,md5('array-'||r::VARCHAR),
       'table-arrays','snapshot-1','string',md5('member:'||(r%%1000)::VARCHAR),'key-v1',
	       'members/members.roles',(r%%3)::VARCHAR||'/'||((r+o)%%4)::VARCHAR,2,1,
       'field-occurrence-v1','typed-equality-v1'
FROM range(%d) records(r), range(3) occurrence(o)
UNION ALL
SELECT 'tenant','default','controls','control_'||lpad(f::VARCHAR,3,'0'),'control-'||r::VARCHAR,1,md5('control-'||r::VARCHAR),
	       'table-controls','snapshot-1','string',md5('active'),'key-v1','','',0,1,
       'field-occurrence-v1','typed-equality-v1'
FROM range(100) records(r), range(128) fields(f)`, targetRecords, referenceRows, wideRecords, wideFields, arrayRecords)
	if _, err = db.ExecContext(ctx, create); err != nil {
		t.Fatal(err)
	}
	inputBuild := time.Since(started)
	wantRows := targetRecords + referenceRows + wideRecords*wideFields + arrayRecords*3 + 100*128
	var inputRows int64
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM fv_input").Scan(&inputRows); err != nil || inputRows != wantRows {
		t.Fatalf("input rows=%d want=%d err=%v", inputRows, wantRows, err)
	}

	layoutA := filepath.Join(root, "layout-a")
	layoutB := filepath.Join(root, "layout-b")
	postings := filepath.Join(root, "postings")
	if err = os.Mkdir(layoutA, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(layoutB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(postings, 0o700); err != nil {
		t.Fatal(err)
	}

	started = time.Now()
	for _, collection := range []string{"target", "reference", "wide", "arrays", "controls"} {
		query := "SELECT * FROM fv_input WHERE collection='" + sqlString(collection) + "' ORDER BY field_id,value_type,value_digest,record_id,array_ordinal_lineage"
		writeParquet(t, ctx, db, query, filepath.Join(layoutA, collection+".parquet"))
	}
	buildA := time.Since(started)

	started = time.Now()
	for bucket := int64(0); bucket < buckets; bucket++ {
		query := fmt.Sprintf("SELECT * FROM fv_input WHERE hash(field_id)%%%d=%d ORDER BY field_id,value_type,value_digest,record_id,array_ordinal_lineage", buckets, bucket)
		writeParquet(t, ctx, db, query, filepath.Join(layoutB, fmt.Sprintf("bucket-%02d.parquet", bucket)))
	}
	buildB := time.Since(started)

	started = time.Now()
	for bucket := int64(0); bucket < postingBuckets; bucket++ {
		query := fmt.Sprintf(`SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id,
count(DISTINCT record_id)::BIGINT records,sum(occurrence_count)::BIGINT occurrences,
'field-occurrence-v1' extraction_version,'typed-equality-v1' normalization_version
		FROM fv_input WHERE hash(value_digest)%%%d=%d GROUP BY ALL ORDER BY value_type,value_digest,collection,field_id`, postingBuckets, bucket)
		writeParquet(t, ctx, db, query, filepath.Join(postings, fmt.Sprintf("bucket-%02d.parquet", bucket)))
	}
	postingsBuild := time.Since(started)

	metricsA := verifyFV1Layout(t, ctx, db, layoutA, false, buckets, wantRows, targetRecords, referenceRows, arrayRecords)
	metricsB := verifyFV1Layout(t, ctx, db, layoutB, true, buckets, wantRows, targetRecords, referenceRows, arrayRecords)
	var postingRows, matchedPostings, commonFields int64
	postingPattern := filepath.Join(postings, "*.parquet")
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", postingPattern).Scan(&postingRows); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?) l JOIN read_parquet(?) r USING (tenant,namespace,value_type,value_digest,digest_key_id)
WHERE l.collection='reference' AND l.field_id='owner_reference' AND r.collection='target' AND r.field_id='opaque_target_key'`, postingPattern, postingPattern).Scan(&matchedPostings); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(DISTINCT field_id) FROM read_parquet(?) WHERE collection='controls'`, postingPattern).Scan(&commonFields); err != nil {
		t.Fatal(err)
	}
	if matchedPostings != referenceRows || commonFields != 128 {
		t.Fatalf("posting recovery matched=%d common_fields=%d", matchedPostings, commonFields)
	}
	postingsBytes, postingsFiles := treeSize(t, postings)
	t.Logf("FV1 input_rows=%d input_build=%s memory=256MB threads=2 target=%d sparse_reference=%d wide=%dx%d nested_array_occurrences=%d", inputRows, inputBuild, targetRecords, referenceRows, wideRecords, wideFields, arrayRecords*3)
	t.Logf("FV1 layout=A bytes=%d files=%d build=%s exact_measure=%s target_cardinality=%s array_measure=%s", metricsA.bytes, metricsA.files, buildA, metricsA.measure, metricsA.cardinality, metricsA.arrays)
	t.Logf("FV1 layout=B bytes=%d files=%d build=%s exact_measure=%s target_cardinality=%s array_measure=%s", metricsB.bytes, metricsB.files, buildB, metricsB.measure, metricsB.cardinality, metricsB.arrays)
	t.Logf("FV1 postings rows=%d bytes=%d files=%d build=%s sparse_matches=%d common_value_fields=%d common_group_requires_bounded_truncation=true", postingRows, postingsBytes, postingsFiles, postingsBuild, matchedPostings, commonFields)
}

type fv1Metrics struct {
	bytes, files int64
	measure      time.Duration
	cardinality  time.Duration
	arrays       time.Duration
}

func verifyFV1Layout(t *testing.T, ctx context.Context, db *sql.DB, root string, bucketed bool, buckets, wantRows, targetRecords, referenceRows, arrayRecords int64) fv1Metrics {
	t.Helper()
	pattern := filepath.Join(root, "*.parquet")
	var rows int64
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", pattern).Scan(&rows); err != nil || rows != wantRows {
		t.Fatalf("layout %s rows=%d want=%d err=%v", root, rows, wantRows, err)
	}
	path := func(collection, field string) string {
		if !bucketed {
			return filepath.Join(root, collection+".parquet")
		}
		var bucket int64
		if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT hash(?)%%%d", buckets), field).Scan(&bucket); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(root, fmt.Sprintf("bucket-%02d.parquet", bucket))
	}
	targetPath, referencePath := path("target", "opaque_target_key"), path("reference", "owner_reference")
	started := time.Now()
	var matched, joinPairs int64
	if err := db.QueryRowContext(ctx, `WITH l AS (SELECT value_digest,count(DISTINCT record_id)::BIGINT members FROM read_parquet(?) WHERE collection='reference' AND field_id='owner_reference' GROUP BY value_digest),
r AS (SELECT value_digest,count(DISTINCT record_id)::BIGINT members FROM read_parquet(?) WHERE collection='target' AND field_id='opaque_target_key' GROUP BY value_digest)
SELECT count(*),coalesce(sum(l.members*r.members),0) FROM l JOIN r USING(value_digest)`, referencePath, targetPath).Scan(&matched, &joinPairs); err != nil {
		t.Fatal(err)
	}
	measure := time.Since(started)
	if matched != referenceRows || joinPairs != referenceRows {
		t.Fatalf("layout %s overlap=%d pairs=%d", root, matched, joinPairs)
	}
	started = time.Now()
	var cardinality int64
	if err := db.QueryRowContext(ctx, `SELECT count(DISTINCT value_digest) FROM read_parquet(?) WHERE collection='target' AND field_id='opaque_target_key'`, targetPath).Scan(&cardinality); err != nil {
		t.Fatal(err)
	}
	cardinalityTime := time.Since(started)
	if cardinality != targetRecords {
		t.Fatalf("layout %s cardinality=%d", root, cardinality)
	}
	started = time.Now()
	var occurrences, memberships, parents, completeLineage int64
	arrayPath := path("arrays", "member_key")
	if err := db.QueryRowContext(ctx, `SELECT sum(occurrence_count),count(DISTINCT record_id||chr(0)||value_digest),count(DISTINCT record_id),
count(*) FILTER (WHERE lineage_depth=2 AND array_field_lineage='members/members.roles' AND array_ordinal_lineage!='')
FROM read_parquet(?) WHERE collection='arrays' AND field_id='member_key'`, arrayPath).Scan(&occurrences, &memberships, &parents, &completeLineage); err != nil {
		t.Fatal(err)
	}
	arrayTime := time.Since(started)
	if occurrences != arrayRecords*3 || memberships != arrayRecords || parents != arrayRecords || completeLineage != arrayRecords*3 {
		t.Fatalf("layout %s array occurrences=%d memberships=%d parents=%d complete_lineage=%d", root, occurrences, memberships, parents, completeLineage)
	}
	bytes, files := treeSize(t, root)
	return fv1Metrics{bytes: bytes, files: files, measure: measure, cardinality: cardinalityTime, arrays: arrayTime}
}

func treeSize(t *testing.T, path string) (bytes, files int64) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.IsDir() {
		return info.Size(), 1
	}
	if err = filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err == nil {
			bytes += info.Size()
			files++
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return bytes, files
}

func sqlString(value string) string { return strings.ReplaceAll(value, "'", "''") }
