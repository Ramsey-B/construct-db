package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestPrepareFieldValueBulkPlanSelectiveExactAndRestartable(t *testing.T) {
	ctx := context.Background()
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "live", Snapshot: "schema-1"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	inputs := make([]BulkInput, 0, 9)
	for i := 0; i < 8; i++ {
		raw := fmt.Sprintf(`{"owners":[{"id":"user-%d"},{"id":"delegate-%d"}],"account_id":%d,"created":"2026-10-%02dT12:00:00Z","tiny":%d,"enabled":true}`, i, i, 1000+i, i+1, i%2)
		inputs = append(inputs, BulkInput{RecordID: fmt.Sprintf("device-%02d", i), Revision: 1, OperationID: fmt.Sprintf("write-%d", i), Raw: []byte(raw)})
		if err := profiler.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	inputs = append(inputs, BulkInput{RecordID: "removed", Revision: 2, OperationID: "delete-removed", Deleted: true})
	sourceDir := filepath.Join(t.TempDir(), "source")
	if _, err = PrepareBulkImport(ctx, sourceDir, collection, sliceBulkSource(inputs), BulkPlanOptions{
		Partitions: 1, MaxPartitionBytes: 1 << 20, Workers: 1, Segment: BulkSegmentOptions{BatchRows: 4},
	}); err != nil {
		t.Fatal(err)
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "test-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	source := fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "42"}
	build := func(output string) FieldValueBulkPlan {
		plan, buildErr := PrepareFieldValueBulkPlan(ctx, sourceDir, output, "fv", profiler.Summary(),
			profiler.DiscoverySignatures(), source, extractor, FieldValueBulkOptions{BatchRows: 3})
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		return plan
	}
	firstDir := filepath.Join(t.TempDir(), "derived")
	first := build(firstDir)
	if first.Version != fieldValueBulkPlanVersion || first.SourceRecords != 9 || first.IndexedRecords != 8 ||
		first.OccurrenceRows != 32 || first.PostingRows != 32 || len(first.SelectedFieldIDs) != 3 || len(first.Segments) != 1 {
		t.Fatalf("unexpected field-value bulk plan: %+v", first)
	}
	if first.Segments[0].IndexedRecords != 8 || !first.Segments[0].Occurrences.present() || !first.Segments[0].Postings.present() {
		t.Fatalf("unexpected derived segment: %+v", first.Segments[0])
	}
	for i, staged := range []FieldValueBulkFile{first.Segments[0].Occurrences, first.Segments[0].Postings} {
		expected := fieldValueOccurrenceArrowSchema()
		if i == 1 {
			expected = fieldValuePostingArrowSchema()
		}
		rows, bytes, digest, evidenceErr := fieldValueBulkFileEvidence(filepath.Join(firstDir, staged.Path), expected)
		if evidenceErr != nil || rows != staged.Rows || bytes != staged.FileBytes || digest != staged.SHA256 {
			t.Fatalf("file evidence rows=%d bytes=%d digest=%s err=%v want=%+v", rows, bytes, digest, evidenceErr, staged)
		}
	}
	manifest, err := os.ReadFile(filepath.Join(firstDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var restored FieldValueBulkPlan
	if json.Unmarshal(manifest, &restored) != nil || !reflect.DeepEqual(first, restored) {
		t.Fatal("field-value manifest did not round trip")
	}
	loaded, manifestDigest, err := LoadFieldValueBulkPlan(ctx, firstDir)
	if err != nil || manifestDigest == "" || !reflect.DeepEqual(first, loaded) {
		t.Fatalf("deep load differs: digest=%s err=%v\nloaded=%+v", manifestDigest, err, loaded)
	}

	ownerID := jsonprofile.StableFieldID(collection, `$["owners"][]["id"]`)
	accountID := jsonprofile.StableFieldID(collection, `$["account_id"]`)
	assertBulkOccurrenceLineage(t, filepath.Join(firstDir, first.Segments[0].Occurrences.Path), ownerID, accountID, jsonprofile.StableFieldID(collection, `$["tiny"]`), source)
	assertBulkFieldValuePublication(t, firstDir, first)

	second := build(filepath.Join(t.TempDir(), "derived"))
	if first.Operation != second.Operation || first.SourceManifestDigest != second.SourceManifestDigest ||
		first.Segments[0].Occurrences.SHA256 != second.Segments[0].Occurrences.SHA256 ||
		first.Segments[0].Postings.SHA256 != second.Segments[0].Postings.SHA256 {
		t.Fatalf("restart changed immutable identities\nfirst=%+v\nsecond=%+v", first, second)
	}
	shortSummary := profiler.Summary()
	shortSummary.RecordsSeen--
	shortSummary.RecordsProfiled--
	rejectedDir := filepath.Join(t.TempDir(), "population-mismatch")
	if _, err = PrepareFieldValueBulkPlan(ctx, sourceDir, rejectedDir, "fv", shortSummary,
		profiler.DiscoverySignatures(), source, extractor, FieldValueBulkOptions{}); err == nil {
		t.Fatal("schema/source population mismatch was accepted")
	}
	if _, statErr := os.Stat(rejectedDir); !os.IsNotExist(statErr) {
		t.Fatalf("failed private output was retained: %v", statErr)
	}
	occurrencePath := filepath.Join(firstDir, first.Segments[0].Occurrences.Path)
	tampered, err := os.OpenFile(occurrencePath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tampered.Write([]byte("tamper")); err != nil {
		t.Fatal(err)
	}
	if err = tampered.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = LoadFieldValueBulkPlan(ctx, firstDir); err == nil {
		t.Fatal("tampered derived file passed deep load")
	}
}

func TestEncodeLineageProducesEquivalentJSON(t *testing.T) {
	positions := []fieldvalue.MemberPosition{
		{ArrayFieldID: "plain", Ordinal: 0},
		{ArrayFieldID: "quote\"-newline\n-unicode-☃", Ordinal: 4294967295},
	}
	fields, ordinals, err := encodeLineage(fieldvalue.Occurrence{MemberLineage: positions})
	if err != nil {
		t.Fatal(err)
	}
	var fieldValues []string
	var ordinalValues []uint32
	if err = json.Unmarshal([]byte(fields), &fieldValues); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(ordinals), &ordinalValues); err != nil {
		t.Fatal(err)
	}
	wantFields := []string{positions[0].ArrayFieldID, positions[1].ArrayFieldID}
	wantOrdinals := []uint32{positions[0].Ordinal, positions[1].Ordinal}
	if !reflect.DeepEqual(fieldValues, wantFields) || !reflect.DeepEqual(ordinalValues, wantOrdinals) {
		t.Fatalf("lineage changed: fields=%q ordinals=%q", fields, ordinals)
	}
	if fields, ordinals, err = encodeLineage(fieldvalue.Occurrence{}); err != nil || fields != "[]" || ordinals != "[]" {
		t.Fatalf("empty lineage changed: fields=%q ordinals=%q err=%v", fields, ordinals, err)
	}
}

func TestFieldValueUnitPlansReplayUnknownCommitsWithoutDuplicates(t *testing.T) {
	ctx := context.Background()
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "current", Snapshot: "schema-cut"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	records := make([]fieldValueBulkRecord, 0, 8)
	for i := 0; i < 8; i++ {
		raw := []byte(fmt.Sprintf(`{"owner":"user-%d","account_id":%d,"enabled":true}`, i, 1000+i))
		if err = profiler.Observe(raw); err != nil {
			t.Fatal(err)
		}
		records = append(records, fieldValueBulkRecord{ID: fmt.Sprintf("device-%02d", i), Revision: 1, Raw: raw, Proof: hashString(string(raw))})
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "test-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	source := fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "42"}
	build := func(from, to int, idByte, versionByte byte) (string, FieldValueBulkPlan) {
		dir := filepath.Join(t.TempDir(), "unit")
		unit := schemacatalog.SourceUnit{ID: fmt.Sprintf("%064x", idByte), Version: fmt.Sprintf("%064x", versionByte), MaxRecords: int64(to - from)}
		plan, buildErr := prepareFieldValueUnitPlan(ctx, dir, "fv", profiler.Summary(), profiler.DiscoverySignatures(), source, unit,
			extractor, FieldValueBulkOptions{BatchRows: 2}, func(_ context.Context, yield func(fieldValueBulkRecord) error) error {
				for _, record := range records[from:to] {
					if yieldErr := yield(record); yieldErr != nil {
						return yieldErr
					}
				}
				return nil
			})
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		if plan.BuildKind != fieldValueBulkSourceUnit || plan.SourceRecords != int64(to-from) || plan.IndexedRecords != int64(to-from) {
			t.Fatalf("unexpected unit plan: %+v", plan)
		}
		return dir, plan
	}
	firstDir, first := build(0, 4, 1, 2)
	secondDir, second := build(4, 8, 3, 4)

	databasePath := filepath.Join(t.TempDir(), "fieldvalues.duckdb")
	open := func(ctx context.Context) (*sql.DB, error) {
		db, openErr := sql.Open("duckdb", databasePath)
		if openErr == nil {
			openErr = db.PingContext(ctx)
		}
		return db, openErr
	}
	db, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var catalog string
	if err = db.QueryRow("SELECT current_database()").Scan(&catalog); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE SCHEMA fv"); err != nil {
		t.Fatal(err)
	}
	occurrencePath := filepath.Join(firstDir, first.Segments[0].Occurrences.Path)
	postingPath := filepath.Join(firstDir, first.Segments[0].Postings.Path)
	if _, err = db.Exec("CREATE TABLE fv.occurrences AS SELECT * FROM read_parquet(" + bulkSQLLiteral(occurrencePath) + ") WHERE false"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE fv.occurrences_p AS SELECT * FROM read_parquet(" + bulkSQLLiteral(postingPath) + ") WHERE false"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	lake, err := NewFieldValueLake(open, catalog, "fv", "occurrences", 16)
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err = lake.ApplyBulkUnit(ctx, firstDir, true); err != nil {
			t.Fatalf("first-unit unknown-outcome replay %d: %v", attempt+1, err)
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err = lake.ApplyBulkUnit(ctx, secondDir, false); err != nil {
			t.Fatalf("later-unit unknown-outcome replay %d: %v", attempt+1, err)
		}
	}
	db, err = open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var occurrences, postings int64
	if err = db.QueryRow("SELECT (SELECT count(*) FROM fv.occurrences),(SELECT count(*) FROM fv.occurrences_p)").Scan(&occurrences, &postings); err != nil {
		t.Fatal(err)
	}
	if occurrences != first.OccurrenceRows+second.OccurrenceRows || postings != first.PostingRows+second.PostingRows {
		t.Fatalf("unit replay changed totals: occurrences=%d postings=%d", occurrences, postings)
	}
}

func assertBulkFieldValuePublication(t *testing.T, planDir string, plan FieldValueBulkPlan) {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "fieldvalues.duckdb")
	open := func(ctx context.Context) (*sql.DB, error) {
		db, err := sql.Open("duckdb", databasePath)
		if err != nil {
			return nil, err
		}
		if err = db.PingContext(ctx); err != nil {
			db.Close()
			return nil, err
		}
		return db, nil
	}
	db, err := open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var catalog string
	if err = db.QueryRow("SELECT current_database()").Scan(&catalog); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE SCHEMA fv"); err != nil {
		t.Fatal(err)
	}
	occurrencePath := filepath.Join(planDir, plan.Segments[0].Occurrences.Path)
	postingPath := filepath.Join(planDir, plan.Segments[0].Postings.Path)
	if _, err = db.Exec("CREATE TABLE fv.occurrences AS SELECT * FROM read_parquet(" + bulkSQLLiteral(occurrencePath) + ") WHERE false"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE fv.occurrences_p AS SELECT * FROM read_parquet(" + bulkSQLLiteral(postingPath) + ") WHERE false"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	lake, err := NewFieldValueLake(open, catalog, "fv", "occurrences", 16)
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		published, publishErr := lake.ApplyBulkRebuild(context.Background(), planDir)
		if publishErr != nil || published.IndexedRecords != plan.IndexedRecords || published.OccurrenceRows != plan.OccurrenceRows || published.PostingRows != plan.PostingRows {
			t.Fatalf("bulk publish attempt %d result=%+v err=%v", attempt+1, published, publishErr)
		}
	}
	db, err = open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var occurrences, postings int64
	if err = db.QueryRow("SELECT (SELECT count(*) FROM fv.occurrences),(SELECT count(*) FROM fv.occurrences_p)").Scan(&occurrences, &postings); err != nil {
		t.Fatal(err)
	}
	if occurrences != plan.OccurrenceRows || postings != plan.PostingRows {
		t.Fatalf("replacement duplicated rows: occurrences=%d postings=%d", occurrences, postings)
	}
}

func assertBulkOccurrenceLineage(t *testing.T, path, ownerID, accountID, tinyID string, source fieldvalue.SourceCut) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reader, err := file.NewParquetReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: 4}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	records, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer records.Release()
	owners, accounts, tiny := 0, 0, 0
	for records.Next() {
		batch := records.RecordBatch()
		if batch.NumCols() != 20 {
			t.Fatalf("occurrence columns=%d, want 20", batch.NumCols())
		}
		fieldIDs := batch.Column(3).(*array.String)
		tableUUIDs := batch.Column(7).(*array.String)
		snapshots := batch.Column(8).(*array.String)
		fieldLineage := batch.Column(13).(*array.String)
		ordinalLineage := batch.Column(14).(*array.String)
		depth := batch.Column(15).(*array.Int32)
		for i := 0; i < int(batch.NumRows()); i++ {
			if tableUUIDs.Value(i) != source.TableUUID || snapshots.Value(i) != source.Snapshot {
				t.Fatal("derived row lost authoritative source binding")
			}
			switch fieldIDs.Value(i) {
			case ownerID:
				owners++
				if depth.Value(i) != 1 || fieldLineage.Value(i) == "[]" || ordinalLineage.Value(i) != "[0]" && ordinalLineage.Value(i) != "[1]" {
					t.Fatalf("owner lineage fields=%s ordinals=%s depth=%d", fieldLineage.Value(i), ordinalLineage.Value(i), depth.Value(i))
				}
			case accountID, tinyID:
				if fieldIDs.Value(i) == accountID {
					accounts++
				} else {
					tiny++
				}
				if depth.Value(i) != 0 || fieldLineage.Value(i) != "[]" || ordinalLineage.Value(i) != "[]" {
					t.Fatalf("scalar lineage fields=%s ordinals=%s depth=%d", fieldLineage.Value(i), ordinalLineage.Value(i), depth.Value(i))
				}
			default:
				t.Fatalf("unselected field written: %s", fieldIDs.Value(i))
			}
		}
	}
	if err := records.Err(); err != nil {
		t.Fatal(err)
	}
	if owners != 16 || accounts != 8 || tiny != 8 {
		t.Fatalf("owner/account/tiny occurrences=%d/%d/%d, want 16/8/8", owners, accounts, tiny)
	}
}
