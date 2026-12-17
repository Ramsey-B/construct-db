package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestPrepareFieldValueGroupPlanIsDeterministicAndBucketConforming(t *testing.T) {
	var phases []FieldValuePhaseEvent
	ctx := WithFieldValuePhaseObserver(context.Background(), func(event FieldValuePhaseEvent) {
		phases = append(phases, event)
	})
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "current", Snapshot: "schema-cut"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	records := make([]fieldValueBulkRecord, 12)
	for i := range records {
		raw := []byte(fmt.Sprintf(`{"owner":"user-%02d","account_id":%d,"enabled":true,"created":"2026-10-27T12:00:00Z"}`, i, 1000+i))
		if err = profiler.Observe(raw); err != nil {
			t.Fatal(err)
		}
		records[i] = fieldValueBulkRecord{ID: fmt.Sprintf("device-%02d", len(records)-1-i), Revision: 1, Raw: raw, Proof: hashString(string(raw))}
	}
	units := []schemacatalog.SourceUnit{
		{ID: fmt.Sprintf("%064x", 1), Version: fmt.Sprintf("%064x", 11), MaxRecords: 6, MaxBytes: 100},
		{ID: fmt.Sprintf("%064x", 2), Version: fmt.Sprintf("%064x", 12), MaxRecords: 6, MaxBytes: 200},
		{ID: fmt.Sprintf("%064x", 3), Version: fmt.Sprintf("%064x", 13), MaxRecords: 4, MaxBytes: 300}, // fully deleted in the protected cut
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "test-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	source := fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "42"}
	build := func(dir string) FieldValueBulkPlan {
		plan, buildErr := prepareFieldValueGroupPlan(ctx, dir, "fv", profiler.Summary(), profiler.DiscoverySignatures(), source,
			units, extractor, 16, FieldValueBulkOptions{BatchRows: 3, orderParents: true}, func(_ context.Context, unit schemacatalog.SourceUnit, yield func(fieldValueBulkRecord) error) error {
				if unit.ID == units[2].ID {
					return nil
				}
				start := 0
				if unit.ID == units[1].ID {
					start = 6
				}
				for _, record := range records[start : start+6] {
					if yieldErr := yield(record); yieldErr != nil {
						return yieldErr
					}
				}
				return nil
			})
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		return plan
	}
	firstDir := filepath.Join(t.TempDir(), "group")
	first := build(firstDir)
	if first.BuildKind != fieldValueBulkSourceGroup || first.SourceRecords != 12 || first.IndexedRecords != 12 ||
		len(first.Units) != 3 || first.Units[2].SourceRecords != 0 || len(first.OccurrenceFiles) == 0 || len(first.PostingFiles) == 0 || first.OccurrenceBuckets != 16 || first.PostingBuckets != 32 {
		t.Fatalf("unexpected grouped plan: %+v", first)
	}
	if len(phases) != 1 || phases[0].Phase != "group_stage" || !phases[0].Success || phases[0].Elapsed <= 0 ||
		phases[0].Units != 3 || phases[0].DeclaredSourceRecords != 16 || phases[0].DeclaredSourceBytes != 600 ||
		phases[0].SourceRecords != first.SourceRecords || phases[0].IndexedRecords != first.IndexedRecords ||
		phases[0].OccurrenceRows != first.OccurrenceRows || phases[0].PostingRows != first.PostingRows ||
		phases[0].OutputFiles != len(first.OccurrenceFiles)+len(first.PostingFiles) || phases[0].OutputBytes <= 0 ||
		phases[0].SourceReadElapsed < 0 || phases[0].ExtractElapsed <= 0 || phases[0].OccurrenceWriteElapsed <= 0 ||
		phases[0].PostingWriteElapsed <= 0 || phases[0].FinishElapsed <= 0 {
		t.Fatalf("unexpected grouped phase telemetry: %+v", phases)
	}
	loaded, _, err := LoadFieldValueBulkPlan(ctx, firstDir)
	if err != nil || !reflect.DeepEqual(first, loaded) {
		t.Fatalf("group plan did not deep-verify: %v", err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	assertBuckets := func(files []FieldValueBulkFile, column string, buckets int) {
		t.Helper()
		for _, staged := range files {
			var inversions int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM (
 SELECT record_id, lag(record_id) OVER (ORDER BY file_row_number) AS prev
 FROM read_parquet(?,file_row_number=true)) WHERE record_id<prev`, filepath.Join(firstDir, staged.Path)).Scan(&inversions); err != nil || inversions != 0 {
				t.Fatalf("unordered record IDs in %s: %d %v", staged.Path, inversions, err)
			}
			rows, queryErr := db.QueryContext(ctx, "SELECT DISTINCT "+column+" FROM read_parquet(?)", filepath.Join(firstDir, staged.Path))
			if queryErr != nil {
				t.Fatal(queryErr)
			}
			for rows.Next() {
				var value string
				if queryErr = rows.Scan(&value); queryErr != nil || staged.Bucket == nil || icebergStringBucket(value, buckets) != *staged.Bucket {
					rows.Close()
					t.Fatalf("file %s escaped bucket %v with %s=%q: %v", staged.Path, staged.Bucket, column, value, queryErr)
				}
			}
			if queryErr = rows.Err(); queryErr != nil {
				rows.Close()
				t.Fatal(queryErr)
			}
			rows.Close()
		}
	}
	assertBuckets(first.OccurrenceFiles, "field_id", first.OccurrenceBuckets)
	assertBuckets(first.PostingFiles, "value_digest", first.PostingBuckets)
	for _, staged := range first.OccurrenceFiles {
		var bloomGroups int
		if err = db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE bloom_filter_offset IS NOT NULL OR bloom_filter_length IS NOT NULL)
FROM parquet_metadata(?) WHERE path_in_schema='value_digest'`, filepath.Join(firstDir, staged.Path)).Scan(&bloomGroups); err != nil {
			t.Fatal(err)
		}
		if bloomGroups != 0 {
			t.Fatalf("occurrence file %s unexpectedly carries value_digest Bloom data", staged.Path)
		}
	}
	for _, staged := range first.PostingFiles {
		var rowGroups, bloomGroups int
		var bloomBytes int64
		if err = db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE bloom_filter_offset IS NOT NULL AND bloom_filter_length>0),sum(bloom_filter_length)
FROM parquet_metadata(?) WHERE path_in_schema='value_digest'`, filepath.Join(firstDir, staged.Path)).Scan(&rowGroups, &bloomGroups, &bloomBytes); err != nil {
			t.Fatal(err)
		}
		if rowGroups < 1 || bloomGroups != rowGroups {
			t.Fatalf("posting file %s lacks value_digest Bloom coverage: %d/%d", staged.Path, bloomGroups, rowGroups)
		}
		if bloomBytes > int64(rowGroups)*1024 {
			t.Fatal("tiny posting file retained a full-capacity Bloom filter", staged.Rows, bloomBytes)
		}
	}
	second := build(filepath.Join(t.TempDir(), "group"))
	if first.Operation != second.Operation || len(first.OccurrenceFiles) != len(second.OccurrenceFiles) || len(first.PostingFiles) != len(second.PostingFiles) {
		t.Fatal("restart changed grouped identities")
	}
	for i := range first.OccurrenceFiles {
		if first.OccurrenceFiles[i].SHA256 != second.OccurrenceFiles[i].SHA256 || *first.OccurrenceFiles[i].Bucket != *second.OccurrenceFiles[i].Bucket {
			t.Fatal("restart changed occurrence bucket files")
		}
	}
	for i := range first.PostingFiles {
		if first.PostingFiles[i].SHA256 != second.PostingFiles[i].SHA256 || *first.PostingFiles[i].Bucket != *second.PostingFiles[i].Bucket {
			t.Fatal("restart changed posting bucket files")
		}
	}
	oversized := append([]schemacatalog.SourceUnit(nil), units[:2]...)
	oversized[0].MaxBytes = fieldValueGroupMaxBytes/2 + 1
	oversized[1].MaxBytes = fieldValueGroupMaxBytes/2 + 1
	if _, err = prepareFieldValueGroupPlan(ctx, filepath.Join(t.TempDir(), "oversized"), "fv", profiler.Summary(), profiler.DiscoverySignatures(), source,
		oversized, extractor, 16, FieldValueBulkOptions{}, func(context.Context, schemacatalog.SourceUnit, func(fieldValueBulkRecord) error) error { return nil }); !errors.Is(err, fieldvalue.ErrInvalid) {
		t.Fatalf("oversized physical group was accepted: %v", err)
	}
	if len(phases) != 3 || phases[2].Phase != "group_stage" || phases[2].Success || phases[2].Elapsed <= 0 {
		t.Fatalf("failed grouped stage was not observed: %+v", phases)
	}
}
