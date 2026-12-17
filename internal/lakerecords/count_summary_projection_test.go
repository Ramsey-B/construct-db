package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"

	"jsonstorage/internal/fieldvalue"
)

func countSummaryCoverage(collection string, records int64) fieldvalue.Coverage {
	return fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: "tenant-a", Namespace: "default", Collection: collection},
		Source: fieldvalue.SourceCut{TableUUID: "raw-" + collection, Snapshot: "11"}, Status: "complete",
		ExpectedRecords: records, IndexedRecords: records, Extraction: fieldvalue.ExtractionVersion,
		Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "digest-key"}
}

func countSummaryPathList(paths []string) string {
	quoted := make([]string, len(paths))
	for index, path := range paths {
		quoted[index] = "'" + membershipSQLString(path) + "'"
	}
	return "[" + strings.Join(quoted, ",") + "]"
}

// Count evaluation at the input boundary, so this test detects an accidental
// extra source traversal without relying on a SQL-string assertion or timings.
func TestCountSummaryNativeRouteReadsSourceOnce(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`CREATE SEQUENCE summary_source_visits`); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	coverage := countSummaryCoverage("source", 2)
	input := filepath.Join(root, "source.parquet")
	writeCountSummaryOccurrences(t, input, []fieldvalue.Occurrence{
		countSummaryOccurrence(coverage, "owner", "one", 1, false),
		countSummaryOccurrence(coverage, "owner", "two", 1, false),
		countSummaryOccurrence(coverage, "state", "one", 9, true),
	})
	sourceSQL := `SELECT * FROM read_parquet(?) WHERE nextval('summary_source_visits')>0`
	args := []any{input}
	sources := []fieldvalue.CountSummarySource{{Coverage: coverage,
		Occurrences: fieldvalue.SourceCut{TableUUID: "occ-source", Snapshot: "21"}}}
	rows, err := validateCountSummaryInputs(ctx, db, sourceSQL, args, sources)
	if err != nil {
		t.Fatal(err)
	}
	values, fields := filepath.Join(root, "values.parquet"), filepath.Join(root, "fields.parquet")
	if err = writeCountSummaryArtifacts(ctx, db, sourceSQL, args, root, values, fields, rows, 2048); err != nil {
		t.Fatal(err)
	}
	if err = verifyCountSummaryFiles(ctx, db, values, fields); err != nil {
		t.Fatal(err)
	}
	var visits int64
	if err = db.QueryRow(`SELECT currval('summary_source_visits')`).Scan(&visits); err != nil || visits != 2*rows {
		t.Fatalf("local-file comparison: rows=%d visits=%d err=%v", rows, visits, err)
	}
	if _, err = db.Exec(`CREATE OR REPLACE SEQUENCE summary_source_visits`); err != nil {
		t.Fatal(err)
	}
	native := t.TempDir()
	unit := countSummaryBuildUnit{Collection: coverage.Collection, Source: sources[0], SourceSQL: sourceSQL, SourceArgs: args}
	ranges, partitions, err := routeCountSummaryRecords(ctx, db, unit, native, 2048)
	if err != nil {
		t.Fatal(err)
	}
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, RowGroupRows: 2048, TempDir: t.TempDir()}
	parts, err := reduceLocalCountSummaryRecordRanges(ctx, options, native, ranges, partitions)
	if err != nil {
		t.Fatal(err)
	}
	if err = finishCountSummaryArtifacts(ctx, db, parts, native, filepath.Join(native, "values.parquet"), filepath.Join(native, "fields.parquet"), 2048); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{values, fields} {
		var differences int64
		if err = db.QueryRow(`SELECT count(*) FROM (
(SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?))
UNION ALL
(SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?))
)`, path, filepath.Join(native, filepath.Base(path)), filepath.Join(native, filepath.Base(path)), path).Scan(&differences); err != nil || differences != 0 {
			t.Fatalf("artifact %s differs: %d %v", filepath.Base(path), differences, err)
		}
	}
	if err = db.QueryRow(`SELECT currval('summary_source_visits')`).Scan(&visits); err != nil || visits != rows {
		t.Fatalf("native input was revisited: rows=%d visits=%d err=%v", rows, visits, err)
	}
}

func TestCountSummaryNativeRouteRejectsInvalidEvidenceBeforeSealing(t *testing.T) {
	coverage := countSummaryCoverage("source", 2)
	input := filepath.Join(t.TempDir(), "source.parquet")
	current := countSummaryOccurrence(coverage, "owner", "first", 1, false)
	old := countSummaryOccurrence(coverage, "owner", "second", 1, false)
	old.Origin.Snapshot = "older-raw-cut"
	writeCountSummaryOccurrences(t, input, []fieldvalue.Occurrence{current, old})
	for _, tc := range []struct {
		name, source, content string
		records               int64
		valid                 bool
	}{
		{"bound-mixed-origins", "SELECT * FROM read_parquet(?)", "bound", 2, true},
		{"unbound-mixed-origins", "SELECT * FROM read_parquet(?)", "", 2, false},
		{"wrong-origin-table", "SELECT * REPLACE ('other' AS table_uuid) FROM read_parquet(?)", "bound", 2, false},
		{"wrong-key", "SELECT * REPLACE ('other' AS digest_key_id) FROM read_parquet(?)", "bound", 2, false},
		{"wrong-count", "SELECT * REPLACE (0::BIGINT AS occurrence_count) FROM read_parquet(?)", "bound", 2, false},
		{"null-row-evidence", "SELECT * REPLACE (NULL::BOOLEAN AS known_noise) FROM read_parquet(?)", "bound", 2, false},
		{"empty-coverage", "SELECT * FROM read_parquet(?) WHERE false", "bound", 0, true},
		{"missing-populated-input", "SELECT * FROM read_parquet(?) WHERE false", "bound", 2, false},
		{"unexpected-nonempty-input", "SELECT * FROM read_parquet(?)", "bound", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := coverage
			current.ExpectedRecords, current.IndexedRecords = tc.records, tc.records
			proof := strings.Repeat("a", 64)
			unit := countSummaryBuildUnit{Collection: current.Collection, InputProof: proof, SourceSQL: tc.source, SourceArgs: []any{input},
				Source: fieldvalue.CountSummarySource{Coverage: current, ContentRevision: tc.content,
					Occurrences: fieldvalue.SourceCut{TableUUID: "occ-source", Snapshot: "21"}}}
			root := t.TempDir()
			checkpoint := filepath.Join(root, "records")
			options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, RowGroupRows: 2048, TempDir: t.TempDir()}
			parts, err := prepareCountSummaryRecordParts(t.Context(), openCountCheckpointTest, unit, options, checkpoint, proof)
			if tc.valid {
				if err != nil || parts.InputProof != proof || (parts.Partitions == 0) != (tc.records == 0) {
					t.Fatalf("expected a verified checkpoint: %+v %v", parts, err)
				}
				return
			}
			if !errors.Is(err, ErrEvidence) {
				t.Fatalf("invalid source must fail the evidence check: %v", err)
			}
			if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
				t.Fatalf("invalid source left staged data behind: %v %v", entries, err)
			}
		})
	}
}

func TestCountSummaryNoiseConsistencyAcrossRecordRanges(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Pick real DuckDB hash buckets; never assume hash values are stable across
	// engine versions. Two records in one bucket and one in another distinguish
	// per-parent, within-range and across-range conflicts.
	var first, sameBucket, otherBucket string
	err = db.QueryRow(`WITH ids AS (SELECT 'record-'||i::VARCHAR id,hash('record-'||i::VARCHAR)%2 bucket FROM range(100) r(i))
SELECT min(id) FILTER(WHERE bucket=0),max(id) FILTER(WHERE bucket=0),min(id) FILTER(WHERE bucket=1) FROM ids`).
		Scan(&first, &sameBucket, &otherBucket)
	if err != nil || first == sameBucket {
		t.Fatal("choose record buckets", err)
	}
	for _, tc := range []struct {
		name, second string
		digest       byte
		noise        bool
		wantConflict bool
	}{
		{"same-parent", first, 1, true, true},
		{"same-range", sameBucket, 1, true, true},
		{"different-ranges", otherBucket, 1, true, true},
		{"different-values", otherBucket, 2, true, false},
		{"same-value-agrees-across-ranges", otherBucket, 1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			coverage := countSummaryCoverage("source", 2)
			input := filepath.Join(root, "source.parquet")
			writeCountSummaryOccurrences(t, input, []fieldvalue.Occurrence{
				countSummaryOccurrence(coverage, "label", first, 1, false),
				countSummaryOccurrence(coverage, "label", tc.second, tc.digest, tc.noise),
			})
			values, fields := filepath.Join(root, "values.parquet"), filepath.Join(root, "fields.parquet")
			// The row estimate selects two ranges without a multi-million-row
			// fixture. Exact output counts still come exclusively from input rows.
			err := writeCountSummaryArtifacts(ctx, db, `SELECT * FROM read_parquet(?)`, []any{input},
				root, values, fields, countSummaryPartitionTargetRows+1, 2048)
			if tc.wantConflict {
				if !errors.Is(err, ErrEvidence) || !strings.Contains(err.Error(), "mixed noise") {
					t.Fatalf("inconsistent classifications must reject the build: %v", err)
				}
				if _, statErr := os.Stat(values); !os.IsNotExist(statErr) {
					t.Fatal("conflicting evidence produced a final values artifact", statErr)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if err = verifyCountSummaryFiles(ctx, db, values, fields); err != nil {
				t.Fatal(err)
			} else {
				var memberships, occurrences, distinct, keyed int64
				err := db.QueryRow(`SELECT memberships,occurrences,distinct_values,keyed_records FROM read_parquet(?)`, fields).
					Scan(&memberships, &occurrences, &distinct, &keyed)
				if err != nil || memberships != 2 || occurrences != 2 || distinct != int64(tc.digest) || keyed != 2 {
					t.Fatal("range reduction lost value or parent evidence", memberships, occurrences, distinct, keyed, err)
				}
			}
		})
	}
}

func countSummaryOccurrence(coverage fieldvalue.Coverage, fieldID, recordID string, digest byte, noise bool) fieldvalue.Occurrence {
	return fieldvalue.Occurrence{Scope: coverage.Scope, FieldID: fieldID, RecordID: recordID, RecordRevision: 1,
		ContentProof: "proof-" + recordID, Origin: coverage.Source, Type: fieldvalue.TypeString,
		ValueDigest: fmt.Sprintf("%064x", digest), DigestKeyID: coverage.DigestKeyID, KnownNoise: noise,
		Count: 1, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion}
}

func writeCountSummaryOccurrences(t *testing.T, path string, occurrences []fieldvalue.Occurrence) {
	t.Helper()
	sink, err := newFieldValueParquetSink(path, fieldValueOccurrenceArrowSchema(), 16, 16, compress.Codecs.Zstd, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, occurrence := range occurrences {
		if err = appendFieldValueOccurrence(sink, occurrence); err != nil {
			sink.abort()
			t.Fatal(err)
		}
	}
	if _, err = sink.finish(); err != nil {
		t.Fatal(err)
	}
}

func TestBuildCountSummaryPlanExactAndSourceBound(t *testing.T) {
	ctx := context.Background()
	input := filepath.Join(t.TempDir(), "input")
	if err := os.Mkdir(input, 0o700); err != nil {
		t.Fatal(err)
	}
	left, right := countSummaryCoverage("left", 3), countSummaryCoverage("right", 2)
	writeCountSummaryOccurrences(t, filepath.Join(input, "left.parquet"), []fieldvalue.Occurrence{
		countSummaryOccurrence(left, "user", "l1", 1, false),
		countSummaryOccurrence(left, "user", "l2", 2, false),
		countSummaryOccurrence(left, "state", "l1", 9, true),
	})
	writeCountSummaryOccurrences(t, filepath.Join(input, "right.parquet"), []fieldvalue.Occurrence{
		countSummaryOccurrence(right, "owner", "r1", 1, false),
		countSummaryOccurrence(right, "owner", "r2", 3, false),
		countSummaryOccurrence(right, "status", "r1", 9, true),
	})
	sources := []fieldvalue.CountSummarySource{
		{Coverage: left, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-left", Snapshot: "21"}},
		{Coverage: right, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-right", Snapshot: "22"}},
	}
	destination := filepath.Join(t.TempDir(), "summary")
	plan, err := BuildCountSummaryPlan(ctx, filepath.Join(input, "*.parquet"), destination, sources,
		MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048, TempDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Version != countSummaryPlanVersion || plan.Values.Rows != 6 || plan.Fields.Rows != 4 ||
		!validCountSummaryArtifact(plan.Values) || !validCountSummaryArtifact(plan.Fields) {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	entries, err := os.ReadDir(destination)
	if err != nil || len(entries) != 3 {
		t.Fatalf("plan should contain only its two artifacts and manifest: %v %v", entries, err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var memberships, occurrences int64
	var noise bool
	err = db.QueryRowContext(ctx, `SELECT memberships,occurrences,known_noise FROM read_parquet(?)
WHERE collection='left' AND field_id='state' AND value_digest=?`, plan.Values.Path, fmt.Sprintf("%064x", 9)).
		Scan(&memberships, &occurrences, &noise)
	if err != nil || memberships != 1 || occurrences != 1 || !noise {
		t.Fatalf("noise count memberships=%d occurrences=%d noise=%t err=%v", memberships, occurrences, noise, err)
	}
	var keyed, distinct, maxValues int64
	err = db.QueryRowContext(ctx, `SELECT keyed_records,distinct_values,max_values_per_record FROM read_parquet(?)
WHERE collection='left' AND field_id='user'`, plan.Fields.Path).Scan(&keyed, &distinct, &maxValues)
	if err != nil || keyed != 2 || distinct != 2 || maxValues != 1 {
		t.Fatalf("field totals keyed=%d distinct=%d max_values=%d err=%v", keyed, distinct, maxValues, err)
	}
	loaded, digest, err := LoadCountSummaryPlan(ctx, destination)
	if err != nil || len(digest) != 64 || loaded.SourceProof != plan.SourceProof ||
		loaded.Values.Path != plan.Values.Path || loaded.Fields.Path != plan.Fields.Path {
		t.Fatalf("load digest=%q err=%v loaded=%+v", digest, err, loaded)
	}
	file, err := os.OpenFile(plan.Values.Path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.Write([]byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = LoadCountSummaryPlan(ctx, destination); err == nil {
		t.Fatal("changed summary artifact was accepted")
	}
}

func TestCountSummaryCollectionCheckpointsResumeMergeAndRejectTamper(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	input := filepath.Join(root, "input")
	if err := os.Mkdir(input, 0o700); err != nil {
		t.Fatal(err)
	}
	left, right := countSummaryCoverage("left", 3), countSummaryCoverage("right", 2)
	writeCountSummaryOccurrences(t, filepath.Join(input, "left.parquet"), []fieldvalue.Occurrence{
		countSummaryOccurrence(left, "user", "l1", 1, false),
		countSummaryOccurrence(left, "user", "l2", 2, false),
		countSummaryOccurrence(left, "state", "l1", 9, true),
	})
	writeCountSummaryOccurrences(t, filepath.Join(input, "right.parquet"), []fieldvalue.Occurrence{
		countSummaryOccurrence(right, "owner", "r1", 1, false),
		countSummaryOccurrence(right, "owner", "r2", 3, false),
		countSummaryOccurrence(right, "status", "r1", 9, true),
	})
	sources := []fieldvalue.CountSummarySource{
		{Coverage: left, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-left", Snapshot: "21"}},
		{Coverage: right, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-right", Snapshot: "22"}},
	}
	query := `SELECT tenant,namespace,collection,field_id,record_id,table_uuid,source_snapshot,
value_type,value_digest,digest_key_id,occurrence_count,extraction_version,normalization_version,known_noise
FROM read_parquet(?) WHERE collection=?`
	units := make([]countSummaryBuildUnit, len(sources))
	for index, source := range sources {
		digest := sha256.Sum256([]byte("input:" + source.Coverage.Collection))
		units[index] = countSummaryBuildUnit{Collection: source.Coverage.Collection, Source: source,
			InputProof: hex.EncodeToString(digest[:]), SourceSQL: query,
			SourceArgs: []any{filepath.Join(input, "*.parquet"), source.Coverage.Collection}}
	}
	checkpoint := filepath.Join(root, "checkpoints")
	spill := filepath.Join(root, "spill")
	options := MembershipProjectionBuildOptions{MemoryMiB: 512, SpillMiB: 16384, Threads: 2,
		RowGroupRows: 2048, TempDir: spill}
	var opens atomic.Int64
	open := func(context.Context) (*sql.DB, error) {
		opens.Add(1)
		return sql.Open("duckdb", "")
	}

	// Simulate a timed-out prior turn that completed only one collection.
	first, err := buildCountSummaryUnits(ctx, open, checkpoint, units[:1], options)
	if err != nil || len(first) != 1 {
		t.Fatalf("first unit err=%v artifacts=%+v", err, first)
	}
	leftPath := first[0].Values.Path
	leftInfo, err := os.Stat(leftPath)
	if err != nil {
		t.Fatal(err)
	}
	opens.Store(0)
	all, err := buildCountSummaryUnits(ctx, open, checkpoint, units, options)
	if err != nil || len(all) != 2 || opens.Load() != 1 {
		t.Fatalf("resume err=%v artifacts=%+v opens=%d", err, all, opens.Load())
	}
	leftAfter, err := os.Stat(leftPath)
	if err != nil || !leftAfter.ModTime().Equal(leftInfo.ModTime()) || leftAfter.Size() != leftInfo.Size() {
		t.Fatalf("completed checkpoint was rewritten before=%+v after=%+v err=%v", leftInfo, leftAfter, err)
	}
	mergedRoot := filepath.Join(root, "merged")
	if err = os.Mkdir(mergedRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	plan, err := assembleCountSummaryUnits(ctx, mergedRoot, all, sources, units[0].InputProof, 2)
	if err != nil {
		t.Fatal(err)
	}
	values, fields, err := plan.RowCounts()
	if err != nil || values != 6 || fields != 4 || len(plan.Partitions) != 2 {
		t.Fatalf("assembly err=%v values=%d fields=%d", err, values, fields)
	}
	if err = writeCountSummaryManifest(mergedRoot, plan); err != nil {
		t.Fatal(err)
	}
	if _, _, err = LoadCountSummaryPlan(ctx, mergedRoot); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(leftPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteString("tampered")
	if closeErr := file.Close(); writeErr != nil || closeErr != nil {
		t.Fatal(writeErr, closeErr)
	}
	if _, err = buildCountSummaryUnits(ctx, open, checkpoint, units[:1], options); err == nil ||
		!strings.Contains(err.Error(), "evidence") {
		t.Fatalf("tampered completed checkpoint accepted: %v", err)
	}
}

func TestCountSummaryIncrementalOriginsRequirePublishedContent(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	coverage := countSummaryCoverage("source", 2)
	old := countSummaryOccurrence(coverage, "owner", "one", 1, false)
	old.Origin.Snapshot = "older-raw-cut"
	current := countSummaryOccurrence(coverage, "owner", "two", 1, false)
	root := t.TempDir()
	input := filepath.Join(root, "source.parquet")
	writeCountSummaryOccurrences(t, input, []fieldvalue.Occurrence{old, current})
	source := fieldvalue.CountSummarySource{Coverage: coverage, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-source", Snapshot: "21"}}
	sqlText := `SELECT * FROM read_parquet(?)`
	args := []any{input}
	if _, err = validateCountSummaryInputs(ctx, db, sqlText, args, []fieldvalue.CountSummarySource{source}); !errors.Is(err, ErrEvidence) {
		t.Fatal("legacy mixed origin accepted", err)
	}
	source.ContentRevision = "verified-publication-21"
	rows, err := validateCountSummaryInputs(ctx, db, sqlText, args, []fieldvalue.CountSummarySource{source})
	if err != nil || rows != 2 {
		t.Fatal(rows, err)
	}
	values, fields := filepath.Join(root, "values.parquet"), filepath.Join(root, "fields.parquet")
	if err = writeCountSummaryArtifacts(ctx, db, sqlText, args, root, values, fields, rows, 2048); err != nil {
		t.Fatal(err)
	}
	if err = verifyCountSummaryFiles(ctx, db, values, fields); err != nil {
		t.Fatal(err)
	}
	var memberships, occurrences int64
	if err = db.QueryRow(`SELECT memberships,occurrences FROM read_parquet(?)`, values).Scan(&memberships, &occurrences); err != nil || memberships != 2 || occurrences != 2 {
		t.Fatal("incremental counts", memberships, occurrences, err)
	}
	old.Origin.TableUUID = "wrong-raw-table"
	bad := filepath.Join(root, "wrong.parquet")
	writeCountSummaryOccurrences(t, bad, []fieldvalue.Occurrence{old, current})
	if _, err = validateCountSummaryInputs(ctx, db, sqlText, []any{bad}, []fieldvalue.CountSummarySource{source}); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong origin table accepted", err)
	}
}
