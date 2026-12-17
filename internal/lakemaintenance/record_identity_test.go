package lakemaintenance

import (
	"context"
	"fmt"
	"strconv"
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

func TestRecordIdentityRewrite(t *testing.T) {
	for _, derived := range []bool{false, true} {
		t.Run(fmt.Sprint(derived), func(t *testing.T) { testRecordIdentityRewrite(t, derived) })
	}
}
func testRecordIdentityRewrite(t *testing.T, derived bool) {
	tenantColumn, collectionColumn := "tenant_id", "collection_id"
	if derived {
		tenantColumn, collectionColumn = "tenant", "collection"
	}
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
	fs := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: DefaultBudgets(), exclusive: map[string]bool{}}}
	spec := testScopeSpec()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: tenantColumn, Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: collectionColumn, Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "revision", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 5, Name: "operation_id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 6, Name: "deleted", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 7, Name: "raw_bytes", Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 8, Name: "content_hash", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 9, Name: "profile_json", Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 10, Name: "projection_complete", Type: iceberg.PrimitiveTypes.Bool})
	if recordContentSchema(schema) == derived {
		t.Fatal("raw schema not recognized")
	}
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	tbl := table.New(table.Identifier{"t"}, meta, "", func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
	serial := 0
	changed := ""
	write := func(tenant string, ids ...string) iceberg.DataFile {
		t.Helper()
		serial++
		path := fmt.Sprintf("s3://fixture/t/%d.parquet", serial)
		// Deliberately noncanonical physical column order.
		sc := arrow.NewSchema([]arrow.Field{{Name: "record_id", Type: arrow.BinaryTypes.String}, {Name: tenantColumn, Type: arrow.BinaryTypes.String}, {Name: collectionColumn, Type: arrow.BinaryTypes.String},
			{Name: "revision", Type: arrow.PrimitiveTypes.Int64}, {Name: "operation_id", Type: arrow.BinaryTypes.String},
			{Name: "deleted", Type: arrow.FixedWidthTypes.Boolean}, {Name: "raw_bytes", Type: arrow.BinaryTypes.Binary},
			{Name: "content_hash", Type: arrow.BinaryTypes.String}, {Name: "profile_json", Type: arrow.BinaryTypes.Binary},
			{Name: "projection_complete", Type: arrow.FixedWidthTypes.Boolean}}, nil)
		fields := sc.Fields()
		for i := range fields {
			fields[i].Metadata = arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.Itoa(i + 1)})
		}
		sc = arrow.NewSchema(fields, nil)
		rb := array.NewRecordBuilder(memory.DefaultAllocator, sc)
		defer rb.Release()
		for _, id := range ids {
			rb.Field(0).(*array.StringBuilder).Append(id)
			rb.Field(1).(*array.StringBuilder).Append(tenant)
			rb.Field(2).(*array.StringBuilder).Append("c")
			revision := int64(1)
			op := "op"
			deleted := false
			raw := []byte(" {\"nested\":[1,2],\"id\":\"" + id + "\"} ")
			hash := "hash"
			profile := []byte("{}")
			complete := true
			if id == "a" {
				switch changed {
				case "revision":
					revision = 2
				case "operation_id":
					op = "other"
				case "deleted":
					deleted = true
				case "raw_bytes":
					raw = []byte("different")
				case "content_hash":
					hash = "other"
				case "profile_json":
					profile = []byte("changed")
				case "projection_complete":
					complete = false
				}
			}
			rb.Field(3).(*array.Int64Builder).Append(revision)
			rb.Field(4).(*array.StringBuilder).Append(op)
			rb.Field(5).(*array.BooleanBuilder).Append(deleted)
			rb.Field(6).(*array.BinaryBuilder).Append(raw)
			rb.Field(7).(*array.StringBuilder).Append(hash)
			rb.Field(8).(*array.BinaryBuilder).Append(profile)
			rb.Field(9).(*array.BooleanBuilder).Append(complete)
		}
		r := rb.NewRecordBatch()
		defer r.Release()
		f, err := fs.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w, err := pqarrow.NewFileWriter(sc, f, nil, pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		if err = w.Write(r); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
		in, err := fs.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		info, err := in.Stat()
		in.Close()
		if err != nil {
			t.Fatal(err)
		}
		d, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, path, iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: int32(0)}, nil, nil, int64(len(ids)), info.Size())
		if err != nil {
			t.Fatal(err)
		}
		return d.Build()
	}
	a, b := write("t", "a", "x"), write("t", "b", "y")
	deletes := make([]positionDelete, 10002)
	for i := range deletes {
		deletes[i] = positionDelete{a.FilePath(), 1}
	}
	deletes[len(deletes)-1] = positionDelete{"s3://fixture/unselected.parquet", 0}
	d, err := writePositionDeletes(ctx, fs, tbl, BucketScope{SpecID: spec.ID(), Bucket: 0}, deletes)
	if err != nil {
		t.Fatal(err)
	}
	inputs := []table.FileScanTask{{File: a, DeleteFiles: []iceberg.DataFile{d}}, {File: b}}
	t.Run("rewrite and proof share bounded disk bytes", func(t *testing.T) {
		before := fs.b.snapshot()
		staged, cleanup, err := stageRecordRewrite(ctx, tbl, inputs, DefaultBudgets(), OccurrenceDataLayoutV1)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		afterStage := fs.b.snapshot()
		if afterStage.ReadBytes-before.ReadBytes != a.FileSizeBytes()+b.FileSizeBytes()+d.FileSizeBytes() {
			t.Fatal("staging did not read each input once", before, afterStage)
		}
		result, err := executeLayoutCompaction(ctx, staged, table.CompactionTaskGroup{Tasks: inputs, TotalSizeBytes: a.FileSizeBytes() + b.FileSizeBytes()}, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := verifyRecordIdentityRewrite(ctx, staged, inputs, result); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if after := fs.b.snapshot(); after.ReadBytes != afterStage.ReadBytes || after.Opens != afterStage.Opens {
			t.Fatal("rewrite/proof reread bucket inputs", afterStage, after)
		}
		var rows int64
		for _, out := range result.NewDataFiles {
			rows += out.Count()
		}
		if rows != 3 {
			t.Fatal("position delete was not applied", rows)
		}
	})
	for _, tc := range []struct {
		name, tenant string
		ids          []string
		good         bool
	}{
		{"exact reordered", "t", []string{"y", "a", "b"}, true},
		{"same count duplicate", "t", []string{"a", "a", "b"}, false},
		{"wrong scope", "other", []string{"a", "b", "y"}, false},
		{"resurrect deleted", "t", []string{"a", "x", "b", "y"}, false},
		{"missing", "t", []string{"a", "b"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := write(tc.tenant, tc.ids...)
			ok, err := verifyRecordIdentityRewrite(ctx, tbl, inputs, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, b}, NewDataFiles: []iceberg.DataFile{out}})
			if tc.good != (ok && err == nil) {
				t.Fatal(ok, err)
			}
		})
	}
	for _, column := range []string{"revision", "operation_id", "deleted", "raw_bytes", "content_hash", "profile_json", "projection_complete"} {
		t.Run("changed "+column, func(t *testing.T) {
			changed = column
			out := write("t", "a", "b", "y")
			changed = ""
			if ok, err := verifyRecordIdentityRewrite(ctx, tbl, inputs, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, b}, NewDataFiles: []iceberg.DataFile{out}}); ok || err == nil {
				t.Fatal("same identities concealed changed record", column, ok, err)
			}
		})
	}

	if ok, err := verifyRecordIdentityRewrite(ctx, tbl, inputs, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, a}}); ok || err == nil {
		t.Fatal("duplicate removed file accepted", ok, err)
	}
	t.Run("shared deletes read once and retain task applicability", func(t *testing.T) {
		shared, err := writePositionDeletes(ctx, fs, tbl, BucketScope{SpecID: spec.ID(), Bucket: 0}, []positionDelete{{a.FilePath(), 1}, {b.FilePath(), 1}})
		if err != nil {
			t.Fatal(err)
		}
		out := write("t", "a", "b")
		both := []table.FileScanTask{{File: a, DeleteFiles: []iceberg.DataFile{shared}}, {File: b, DeleteFiles: []iceberg.DataFile{shared}}}
		before := fs.b.snapshot()
		ok, err := verifyRecordIdentityRewrite(ctx, tbl, both, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, b}, NewDataFiles: []iceberg.DataFile{out}})
		if !ok || err != nil {
			t.Fatal(ok, err)
		}
		if opens := fs.b.snapshot().Opens - before.Opens; opens != 4 {
			t.Fatalf("shared delete reread: %d opens, want two inputs + one delete + one output", opens)
		}
		// A delete file can mention a path without applying to that task (e.g.
		// sequence filtering). Staging must not turn it into a global deletion.
		both[1].DeleteFiles = nil
		out = write("t", "a", "b", "y")
		if ok, err = verifyRecordIdentityRewrite(ctx, tbl, both, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, b}, NewDataFiles: []iceberg.DataFile{out}}); !ok || err != nil {
			t.Fatal("delete escaped task applicability", ok, err)
		}
		invalid, err := writePositionDeletes(ctx, fs, tbl, BucketScope{SpecID: spec.ID(), Bucket: 0}, []positionDelete{{a.FilePath(), a.Count()}})
		if err != nil {
			t.Fatal(err)
		}
		both[0].DeleteFiles = []iceberg.DataFile{invalid}
		if ok, err = verifyRecordIdentityRewrite(ctx, tbl, both, table.CompactionGroupResult{OldDataFiles: []iceberg.DataFile{a, b}, NewDataFiles: []iceberg.DataFile{out}}); ok || err == nil {
			t.Fatal("out-of-range delete accepted", ok, err)
		}
	})
}
