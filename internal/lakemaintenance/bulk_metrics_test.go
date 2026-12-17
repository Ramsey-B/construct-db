package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
)

func bulkMetricsSchema() *iceberg.Schema {
	// IDs deliberately differ from both column order and one-based position.
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 19, Name: "tenant", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 7, Name: "value_digest", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 11, Name: "record_id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "revision", Type: iceberg.PrimitiveTypes.Int64})
}

func bulkMetricsSpec() iceberg.PartitionSpec {
	return iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{7}, FieldID: 1000,
		Name: "digest_bucket", Transform: iceberg.BucketTransform{NumBuckets: 32}})
}

func writeBulkMetricsFixture(t *testing.T, path, tenant, digest string, stats bool) BulkRegisterFile {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "tenant", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value_digest", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "record_id", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "revision", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(schema, f, parquet.NewWriterProperties(parquet.WithStats(stats)), pqarrow.DefaultWriterProps())
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for i, rev := range []int64{-9, 200, 0} {
		b.Field(0).(*array.StringBuilder).Append(tenant)
		b.Field(1).(*array.StringBuilder).Append(digest)
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("record-%d", i))
		if i == 2 {
			b.Field(3).AppendNull()
		} else {
			b.Field(3).(*array.Int64Builder).Append(rev)
		}
		r := b.NewRecordBatch()
		err = w.Write(r)
		r.Release()
		if err != nil {
			w.Close()
			t.Fatal(err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	wire, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(wire)
	partition := (iceberg.BucketTransform{NumBuckets: 32}).Apply(iceberg.Optional[iceberg.Literal]{Val: iceberg.NewLiteral(digest), Valid: true})
	bucket := partition.Val.(iceberg.Int32Literal).Value()
	return BulkRegisterFile{Source: path, Digest: hex.EncodeToString(hash[:]), Rows: 3, Bytes: int64(len(wire)), Partition: &bucket}
}

func TestPartitionedBulkFooterMetrics(t *testing.T) {
	tenant := strings.Repeat("shared-prefix-", 4) + "target"
	digest := strings.Repeat("a", 64)
	for _, stats := range []bool{true, false} {
		t.Run(fmt.Sprint(stats), func(t *testing.T) {
			input := writeBulkMetricsFixture(t, filepath.Join(t.TempDir(), "part.parquet"), tenant, digest, stats)
			props := iceberg.Properties{"write.metadata.metrics.default": "truncate(16)"}
			df, err := partitionedBulkDataFile(context.Background(), bulkMetricsSchema(), bulkMetricsSpec(), props, input, "s3://fixture/part.parquet")
			if err != nil {
				t.Fatal(err)
			}
			if len(props) != 1 || df.FilePath() != "s3://fixture/part.parquet" || df.Count() != 3 || df.FileSizeBytes() != input.Bytes || df.Partition()[1000] != *input.Partition {
				t.Fatal("changed physical contract", df, props)
			}
			if !stats {
				if len(df.LowerBoundValues()) != 0 || len(df.UpperBoundValues()) != 0 {
					t.Fatal("invented absent bounds", df)
				}
				return
			}
			if string(df.LowerBoundValues()[19]) != tenant || string(df.UpperBoundValues()[19]) != tenant ||
				string(df.LowerBoundValues()[7]) != digest || string(df.UpperBoundValues()[7]) != digest ||
				int64(binary.LittleEndian.Uint64(df.LowerBoundValues()[3])) != -9 ||
				int64(binary.LittleEndian.Uint64(df.UpperBoundValues()[3])) != 200 ||
				df.ValueCounts()[3] != 3 || df.NullValueCounts()[3] != 1 || len(df.SplitOffsets()) != 3 {
				t.Fatal("footer bounds/counts lost", df.LowerBoundValues(), df.UpperBoundValues(), df.ValueCounts(), df.NullValueCounts(), df.SplitOffsets())
			}
			for _, bad := range []BulkRegisterFile{
				{Source: input.Source, Rows: 4, Bytes: input.Bytes, Partition: input.Partition},
				{Source: input.Source, Rows: 3, Bytes: input.Bytes + 1, Partition: input.Partition},
				{Source: input.Source, Rows: 3, Bytes: input.Bytes},
			} {
				if _, err = partitionedBulkDataFile(context.Background(), bulkMetricsSchema(), bulkMetricsSpec(), nil, bad, "s3://fixture/part.parquet"); err == nil {
					t.Fatal("accepted invalid receipt", bad)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err = partitionedBulkDataFile(ctx, bulkMetricsSchema(), bulkMetricsSpec(), nil, input, "s3://fixture/part.parquet"); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}
