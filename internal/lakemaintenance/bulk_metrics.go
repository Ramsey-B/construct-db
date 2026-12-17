package lakemaintenance

import (
	"context"
	"errors"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Read the already-local immutable Parquet footer, not the uploaded object.
// Bucket partitions cannot be inferred from min/max; staging supplies that
// proven partition separately. Native Iceberg conversion owns type encoding,
// field-ID/name mapping, missing statistics and conservative bound truncation.
// Omitting these metrics makes every shared-shard file a potential match even
// when its tenant, collection or digest is unrelated to the query.
func partitionedBulkDataFile(ctx context.Context, schema *iceberg.Schema, spec iceberg.PartitionSpec,
	props iceberg.Properties, input BulkRegisterFile, destination string) (iceberg.DataFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if spec.NumFields() != 1 || input.Partition == nil {
		return nil, errors.New("partitioned bulk file requires one proven bucket")
	}
	partition := spec.Field(0)
	bucket, ok := partition.Transform.(iceberg.BucketTransform)
	if !ok || *input.Partition < 0 || int(*input.Partition) >= bucket.NumBuckets {
		return nil, errors.New("invalid bulk file bucket")
	}
	metricsProps := indexMetricsProperties(schema, props)
	metrics, err := table.FileToDataFile(ctx, icebergio.LocalFS{}, input.Source, schema, *iceberg.UnpartitionedSpec, 0, metricsProps)
	if err != nil {
		return nil, err
	}
	if metrics.Count() != input.Rows || metrics.FileSizeBytes() != input.Bytes {
		return nil, errors.New("bulk file footer differs from declared rows or bytes")
	}
	builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, destination, iceberg.ParquetFile,
		map[int]any{partition.FieldID: *input.Partition}, nil, nil, metrics.Count(), metrics.FileSizeBytes())
	if err != nil {
		return nil, err
	}
	return builder.ColumnSizes(metrics.ColumnSizes()).ValueCounts(metrics.ValueCounts()).
		NullValueCounts(metrics.NullValueCounts()).NaNValueCounts(metrics.NaNValueCounts()).
		LowerBoundValues(metrics.LowerBoundValues()).UpperBoundValues(metrics.UpperBoundValues()).
		SplitOffsets(metrics.SplitOffsets()).Build(), nil
}

// Shared physical-statistics policy for ingestion and every index rewrite.
func indexMetricsProperties(schema *iceberg.Schema, props iceberg.Properties) iceberg.Properties {
	metricsProps := make(iceberg.Properties, len(props)+7)
	for key, value := range props {
		metricsProps[key] = value
	}
	// These bounded index keys need their complete bounds. Default prefix
	// truncation can collapse distinct tenants or digests with a common prefix.
	// Arbitrary canonical values and user record IDs retain the table's policy.
	for _, name := range []string{"tenant", "namespace", "collection", "field_id", "value_type", "value_digest", "digest_key_id"} {
		if _, exists := schema.FindFieldByName(name); exists {
			metricsProps["write.metadata.metrics.column."+name] = "full"
		}
	}
	return metricsProps
}
