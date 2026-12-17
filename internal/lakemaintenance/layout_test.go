package lakemaintenance

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func layoutCommitProperties(before, after iceberg.Properties, schema *iceberg.Schema) bool {
	expected := maps.Clone(before)
	// Existing upstream rewrite behavior installs a field-ID name mapping once.
	// Only accept the exact mapping for this unchanged schema, not arbitrary DDL.
	if _, ok := expected[table.DefaultNameMappingKey]; !ok {
		if _, added := after[table.DefaultNameMappingKey]; added {
			b, err := json.Marshal(schema.NameMapping())
			if err != nil {
				return false
			}
			expected[table.DefaultNameMappingKey] = string(b)
		}
	}
	return maps.Equal(expected, after)
}

func inspectLayoutFiles(t *testing.T, fs iceio.IO, files []iceberg.DataFile, expectedRows int64) {
	t.Helper()
	groups, pages, totalRows, maxGroup, maxPage := 0, 0, int64(0), int64(0), 0
	for _, df := range files {
		f, err := fs.Open(df.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		r, err := file.NewParquetReader(f)
		if err != nil {
			t.Fatal(err)
		}
		totalRows += r.NumRows()
		for i := 0; i < r.NumRowGroups(); i++ {
			group := r.RowGroup(i)
			groups++
			if n := r.MetaData().RowGroup(i).TotalByteSize(); n > maxGroup {
				maxGroup = n
			}
			for c := 0; c < r.MetaData().Schema.NumColumns(); c++ {
				reader, err := group.GetColumnPageReader(c)
				if err != nil {
					t.Fatal(err)
				}
				for reader.Next() {
					pages++
					if n := len(reader.Page().Data()); n > maxPage {
						maxPage = n
					}
				}
				if err = reader.Err(); err != nil {
					t.Fatal(err)
				}
				reader.Close()
			}
		}
		r.Close()
	}
	if len(files) != 1 || totalRows != expectedRows || groups < 2 || maxGroup > 16<<20 || maxPage > 2<<20 {
		t.Fatalf("layout files=%d rows=%d groups=%d max_group=%d pages=%d max_page=%d", len(files), totalRows, groups, maxGroup, pages, maxPage)
	}
	t.Logf("physical_layout files=%d rows=%d row_groups=%d max_group_uncompressed_bytes=%d pages=%d max_decoded_page_bytes=%d", len(files), totalRows, groups, maxGroup, pages, maxPage)
}

func TestCompactionLayoutIsolation(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "raw_bytes", Type: iceberg.PrimitiveTypes.Binary})
	meta, err := table.NewMetadata(schema, nil, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2", "custom": "preserve", table.ParquetRowGroupSizeBytesKey: "134217728"})
	if err != nil {
		t.Fatal(err)
	}
	original := table.New(table.Identifier{"t"}, meta, "s3://fixture/t/metadata.json", nil, nil)
	before := maps.Clone(meta.Properties())
	writer, err := compactionLayoutTable(original)
	if err != nil {
		t.Fatal(err)
	}
	postingWriter, err := compactionLayoutTable(original, PostingDataLayoutV1)
	if err != nil || postingWriter.Metadata().Properties()["write.parquet.bloom-filter-enabled.column.value_digest"] != "true" ||
		postingWriter.Metadata().Properties()["write.parquet.bloom-filter-max-bytes"] != strconv.Itoa(1<<20) ||
		postingWriter.Metadata().Properties()[table.ParquetPageRowLimitKey] != strconv.Itoa(postingCompactionBatchRows) {
		t.Fatal("posting bloom writer contract", err)
	}
	occurrenceWriter, err := compactionLayoutTable(original, OccurrenceDataLayoutV1)
	if err != nil || occurrenceWriter.Metadata().Properties()[table.ParquetPageRowLimitKey] != strconv.Itoa(occurrenceCompactionBatchRows) || occurrenceWriter.Metadata().Properties()["write.parquet.bloom-filter-enabled.column.value_digest"] != "" {
		t.Fatal("occurrence writer contract", err)
	}
	if !maps.Equal(meta.Properties(), before) || writer.Metadata().Properties()["custom"] != "preserve" || writer.MetadataLocation() != original.MetadataLocation() || writer.Metadata().TableUUID() != meta.TableUUID() || !writer.Schema().Equals(original.Schema()) {
		t.Fatal("changed source contract")
	}
	for key, value := range map[string]int{table.ParquetRowGroupSizeBytesKey: compactionRowGroupBytes, table.ParquetPageSizeBytesKey: compactionPageBytes, table.ParquetDictSizeBytesKey: compactionDictionaryBytes, table.ParquetPageRowLimitKey: compactionBatchRows} {
		if writer.Metadata().Properties()[key] != strconv.Itoa(value) {
			t.Fatal(key)
		}
	}
	mapping, _ := json.Marshal(schema.NameMapping())
	after := maps.Clone(before)
	after[table.DefaultNameMappingKey] = string(mapping)
	if !layoutCommitProperties(before, after, schema) {
		t.Fatal("standard mapping rejected")
	}
	for _, key := range []string{"unrelated", table.ParquetRowGroupSizeBytesKey, table.DefaultNameMappingKey} {
		invalid := maps.Clone(after)
		invalid[key] = "changed"
		if layoutCommitProperties(before, invalid, schema) {
			t.Fatal("unexpected property change accepted", key)
		}
	}
}

// Explicit fixture-only large-group qualification. Uses the production writer
// helper, but does NOT enlarge the operational scheduler's input/output budgets.
// Commit through the original table; retain original snapshot and source files.
func TestLayoutBucketRewrite(t *testing.T) {
	warehouse, name := os.Getenv("LAKE_LAYOUT_WAREHOUSE"), os.Getenv("LAKE_LAYOUT_TABLE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" || name == "" {
		t.Skip("explicit local layout fixture only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	expectedRows := int64(2048)
	if value := os.Getenv("LAKE_LAYOUT_ROWS"); value != "" {
		var err error
		expectedRows, err = strconv.ParseInt(value, 10, 64)
		if err != nil || (expectedRows != 2048 && expectedRows != 8192) {
			t.Fatal("layout qualification rows must be 2048 or 8192")
		}
	}
	cat, err := rest.NewCatalog(ctx, "layout", "http://catalog:8181/catalog", rest.WithWarehouseLocation(warehouse), rest.WithCustomTransport(&http.Transport{}), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}))
	if err != nil {
		t.Fatal(err)
	}
	ident := table.Identifier{"generic", name}
	loaded, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	before := loaded.CurrentSnapshot().SnapshotID
	if os.Getenv("LAKE_LAYOUT_INSPECT") == "1" {
		t.Logf("current_snapshot=%d parent=%v properties=%v", before, loaded.CurrentSnapshot().ParentSnapshotID, loaded.Metadata().Properties())
		if p := loaded.CurrentSnapshot().ParentSnapshotID; p != nil {
			t.Logf("parent_snapshot=%d", *p)
		}
		return
	}
	props := maps.Clone(loaded.Metadata().Properties())
	fs, err := iceio.LoadFS(ctx, iceberg.Properties{"s3.endpoint": "http://minio:9000", "s3.region": "us-east-1", "s3.access-key-id": "lake-local", "s3.secret-access-key": "lake-local-test-password", "s3.force-virtual-addressing": "false"}, loaded.MetadataLocation())
	if err != nil {
		t.Fatal(err)
	}
	tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(context.Context) (iceio.IO, error) { return fs, nil }, &strictCatalog{Catalog: cat, base: before})
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var bytes, rows int64
	for i := range tasks {
		if len(tasks[i].DeleteFiles)+len(tasks[i].EqualityDeleteFiles)+len(tasks[i].DeletionVectorFiles) != 0 {
			t.Fatal("fixture unexpectedly contains deletes")
		}
		tasks[i].File, err = normalizeParquet(tasks[i].File)
		if err != nil {
			t.Fatal(err)
		}
		bytes += tasks[i].File.FileSizeBytes()
		rows += tasks[i].File.Count()
	}
	if rows != expectedRows {
		t.Fatal("unexpected fixture population", rows)
	}
	if os.Getenv("LAKE_LAYOUT_VERIFY") == "1" {
		files := make([]iceberg.DataFile, len(tasks))
		for i := range tasks {
			files[i] = tasks[i].File
		}
		inspectLayoutFiles(t, fs, files, expectedRows)
		original := iceberg.Properties{"write.parquet.compression-codec": "zstd", "write.metadata.delete-after-commit.enabled": "false"}
		if !layoutCommitProperties(original, props, tbl.Schema()) {
			t.Fatal("unexpected persisted properties", props)
		}
		return
	}
	start := time.Now()
	result, err := executeLayoutCompaction(ctx, tbl, table.CompactionTaskGroup{Tasks: tasks, TotalSizeBytes: bytes}, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.NewDataFiles) != 1 {
		t.Fatal("not one consolidated file", len(result.NewDataFiles))
	}
	// Inspect real writer output before commit. Rows/data are never truncated.
	groups, totalRows, maxBytes := 0, int64(0), int64(0)
	for _, df := range result.NewDataFiles {
		f, e := fs.Open(df.FilePath())
		if e != nil {
			t.Fatal(e)
		}
		reader, e := file.NewParquetReader(f)
		if e != nil {
			t.Fatal(e)
		}
		totalRows += reader.NumRows()
		for i := 0; i < reader.NumRowGroups(); i++ {
			n := reader.MetaData().RowGroup(i).TotalByteSize()
			if n > maxBytes {
				maxBytes = n
			}
			groups++
		}
		reader.Close()
	}
	if totalRows != rows || groups < 2 || maxBytes > 16<<20 {
		t.Fatalf("unbounded layout rows=%d groups=%d max_bytes=%d", totalRows, groups, maxBytes)
	}
	inspectLayoutFiles(t, fs, result.NewDataFiles, expectedRows)
	tx := tbl.NewTransaction()
	if err = tx.NewRewrite(iceberg.Properties{"jsonstorage.layout.fixture": "bounded-v1"}).Apply(result.OldDataFiles, result.NewDataFiles, nil).Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	verified, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	if verified.CurrentSnapshot().SnapshotID == before || !layoutCommitProperties(props, verified.Metadata().Properties(), tbl.Schema()) {
		t.Fatal("snapshot/property contract")
	}
	retained := false
	for _, s := range verified.Metadata().Snapshots() {
		retained = retained || s.SnapshotID == before
	}
	if !retained {
		t.Fatal("source snapshot lost")
	}
	for _, task := range tasks {
		f, e := fs.Open(task.File.FilePath())
		if e != nil {
			t.Fatal("source removed", e)
		}
		f.Close()
	}
	t.Logf("input_files=%d output_files=1 rows=%d groups=%d max_group_uncompressed_bytes=%d output_bytes=%d rewrite_ms=%d original_snapshot=%d current_snapshot=%d", len(tasks), rows, groups, maxBytes, result.BytesAfter, time.Since(start).Milliseconds(), before, verified.CurrentSnapshot().SnapshotID)
	if b, e := os.ReadFile("/proc/self/status"); e == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				t.Log(line)
			}
		}
	}
}
