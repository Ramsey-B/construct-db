package lakemaintenance

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/memblob"
)

func TestPositionDeleteRoundtrip(t *testing.T) {
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
	b := &budget{limits: DefaultBudgets(), exclusive: map[string]bool{}}
	fs := boundedIO{IO: cloud, ctx: ctx, b: b}
	spec := testScopeSpec()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
	meta, e := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
	if e != nil {
		t.Fatal(e)
	}
	tbl := table.New(table.Identifier{"t"}, meta, "", func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
	rows := []positionDelete{{"s3://other-bucket/unknown-target", 1}, {"s3://target/a", 0}, {"s3://target/a", 0}, {"s3://target/a", 9}, {"s3://target/b", 2}}
	d, e := writePositionDeletes(ctx, fs, tbl, BucketScope{SpecID: spec.ID(), Bucket: 0}, rows)
	if e != nil {
		t.Fatal(e)
	}
	got, e := readPositionDeletes(ctx, fs, []iceberg.DataFile{d})
	if e != nil || !slices.Equal(got, rows) {
		t.Fatal(got, e)
	}
	if !b.exclusive[d.FilePath()] || string(d.LowerBoundValues()[deletePathID]) != rows[0].Path || string(d.UpperBoundValues()[deletePathID]) != rows[len(rows)-1].Path {
		t.Fatal("provenance/bounds")
	}
	f, e := cloud.Open(d.FilePath())
	if e != nil {
		t.Fatal(e)
	}
	info, e := f.Stat()
	f.Close()
	if e != nil || info.Size() != d.FileSizeBytes() {
		t.Fatal("incorrect output byte count", e)
	}
	// Invalid values must never be silently dropped during consolidation.
	for _, r := range []positionDelete{{"", 0}, {"path", -1}} {
		d, e := writePositionDeletes(ctx, fs, tbl, BucketScope{SpecID: spec.ID()}, []positionDelete{r})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = readPositionDeletes(ctx, fs, []iceberg.DataFile{d}); e == nil {
			t.Fatal("invalid tuple accepted", r)
		}
	}
	// Neither nullable columns nor corrupt files may silently lose a deletion.
	nullSchema := arrow.NewSchema([]arrow.Field{{Name: "file_path", Type: arrow.BinaryTypes.String, Nullable: true}, {Name: "pos", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, nullSchema)
	defer rb.Release()
	rb.Field(0).AppendNull()
	rb.Field(1).AppendNull()
	rec := rb.NewRecordBatch()
	defer rec.Release()
	nullPath := "s3://fixture/t/null.parquet"
	dest, e := cloud.Create(nullPath)
	if e != nil {
		t.Fatal(e)
	}
	fw, e := pqarrow.NewFileWriter(nullSchema, dest, nil, pqarrow.DefaultWriterProps())
	if e != nil {
		t.Fatal(e)
	}
	if e = fw.Write(rec); e != nil {
		t.Fatal(e)
	}
	if e = fw.Close(); e != nil {
		t.Fatal(e)
	}
	_ = dest.Close()
	df, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, nullPath, iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: int32(0)}, nil, nil, 1, 100)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = readPositionDeletes(ctx, fs, []iceberg.DataFile{df.Build()}); e == nil || !strings.Contains(e.Error(), "null") {
		t.Fatal("null not specifically refused", e)
	}
	badPath := "s3://fixture/t/corrupt.parquet"
	if e = cloud.WriteFile(badPath, []byte("not parquet")); e != nil {
		t.Fatal(e)
	}
	df, e = iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, badPath, iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: int32(0)}, nil, nil, 1, 11)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = readPositionDeletes(ctx, fs, []iceberg.DataFile{df.Build()}); e == nil {
		t.Fatal("corruption accepted")
	}
}

func TestPositionDeleteSelectionBudget(t *testing.T) {
	spec := testScopeSpec()
	scope := BucketScope{Snapshot: 1, SpecID: spec.ID(), Bucket: 0}
	var ds []iceberg.DataFile
	for i := 0; i < 66; i++ {
		b, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, fmt.Sprintf("s3://fixture/%03d", i), iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: int32(0)}, nil, nil, 1, 100)
		if e != nil {
			t.Fatal(e)
		}
		ds = append(ds, b.Build())
	}
	tasks := []table.FileScanTask{{DeleteFiles: ds}}
	got, e := selectPositionDeletes(tasks, scope, spec, DefaultBudgets())
	if e != nil || len(got) != 64 {
		t.Fatal(len(got), e)
	}
	limits := DefaultBudgets()
	limits.InputBytes = 199
	if _, e = selectPositionDeletes(tasks, scope, spec, limits); e == nil {
		t.Fatal("input cap bypassed")
	}
	scope.Bucket = 1
	if _, e = selectPositionDeletes(tasks, scope, spec, DefaultBudgets()); e == nil {
		t.Fatal("foreign bucket accepted")
	}
	scope.Bucket = 0
	big, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, ds[0].FilePath(), iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: int32(0)}, nil, nil, deleteRowsLimit, 100)
	if e != nil {
		t.Fatal(e)
	}
	tasks[0].DeleteFiles[0] = big.Build()
	got, e = selectPositionDeletes(tasks, scope, spec, DefaultBudgets())
	if e != nil || len(got) != 64 {
		t.Fatal("large first file stranded fitting files", len(got), e)
	}
	var rows int64
	for _, d := range got {
		rows += d.Count()
		if d.FilePath() == big.Build().FilePath() {
			t.Fatal("oversized candidate selected")
		}
	}
	if rows > deleteRowsLimit {
		t.Fatal("row cap bypassed", rows)
	}
	// Input order cannot change the chosen exact set.
	slices.Reverse(tasks[0].DeleteFiles)
	again, e := selectPositionDeletes(tasks, scope, spec, DefaultBudgets())
	if e != nil || len(again) != len(got) {
		t.Fatal(e)
	}
	for i := range got {
		if again[i].FilePath() != got[i].FilePath() {
			t.Fatal("nondeterministic selection")
		}
	}
}

func TestPostingDeleteScope(t *testing.T) {
	spec := testScopeSpec()
	file := func(bucket int32, content iceberg.ManifestEntryContent) iceberg.DataFile {
		b, e := iceberg.NewDataFileBuilder(spec, content, "s3://fixture/f.parquet", iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: bucket}, nil, nil, 1, 10)
		if e != nil {
			t.Fatal(e)
		}
		return b.Build()
	}
	tasks := []table.FileScanTask{{File: file(0, iceberg.EntryContentData), DeleteFiles: []iceberg.DataFile{file(0, iceberg.EntryContentPosDeletes)}}}
	s, e := postingDeleteScope(tasks, spec, 17)
	if e != nil || s.Snapshot != 17 || s.Bucket != 0 {
		t.Fatal(s, e)
	}
	tasks[0].DeleteFiles = append(tasks[0].DeleteFiles, file(1, iceberg.EntryContentPosDeletes))
	if _, e = postingDeleteScope(tasks, spec, 17); e == nil {
		t.Fatal("mixed bucket accepted")
	}
}
