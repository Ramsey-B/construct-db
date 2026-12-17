package lakemaintenance

import (
	"context"
	"strconv"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// File size and decoder working-set size are independent. These targets rotate
// internal units without forcing every file to be small. Upstream rotates byte
// targets BETWEEN batches, so bound both Arrow and encoding batch rows as well.
// Targets can be exceeded by a batch/large value; they are not input truncation.
const (
	compactionRowGroupBytes       = 8 << 20
	compactionPageBytes           = 256 << 10
	compactionDictionaryBytes     = 1 << 20
	compactionBatchRows           = 8
	postingCompactionBatchRows    = 8192
	occurrenceCompactionBatchRows = 1024
)

func compactionLayoutTable(tbl *table.Table, layout ...string) (*table.Table, error) {
	meta, err := table.MetadataBuilderFromBase(tbl.Metadata(), tbl.MetadataLocation())
	if err != nil {
		return nil, err
	}
	batchRows := compactionBatchRows
	if len(layout) > 0 && layout[0] == PostingDataLayoutV1 {
		batchRows = postingCompactionBatchRows
	}
	if len(layout) > 0 && layout[0] == OccurrenceDataLayoutV1 {
		batchRows = occurrenceCompactionBatchRows
	}
	properties := iceberg.Properties{
		table.ParquetRowGroupSizeBytesKey: strconv.Itoa(compactionRowGroupBytes),
		table.ParquetPageSizeBytesKey:     strconv.Itoa(compactionPageBytes),
		table.ParquetDictSizeBytesKey:     strconv.Itoa(compactionDictionaryBytes),
		table.ParquetPageRowLimitKey:      strconv.Itoa(batchRows),
	}
	if len(layout) > 0 && layout[0] == PostingDataLayoutV1 {
		// iceberg-go translates this standard Iceberg table property into the
		// Arrow per-column writer option. The clone is writer-only, so the
		// physical optimization never mutates table DDL or commit properties.
		properties["write.parquet.bloom-filter-enabled.column.value_digest"] = "true"
		properties["write.parquet.bloom-filter-max-bytes"] = strconv.Itoa(1 << 20)
	}
	if len(layout) > 0 && (layout[0] == OccurrenceDataLayoutV1 || layout[0] == PostingDataLayoutV1) {
		properties = indexMetricsProperties(tbl.Schema(), properties)
	}
	if err = meta.SetProperties(properties); err != nil {
		return nil, err
	}
	built, err := meta.Build()
	if err != nil {
		return nil, err
	}
	// No catalog: this clone can only read/write files. Commit always uses the
	// original table, so these adapter tuning properties never become table DDL
	// or reach DuckDB's incompatible partitioned-table property handling.
	return table.New(tbl.Identifier(), built, tbl.MetadataLocation(), tbl.FS, nil), nil
}

func executeLayoutCompaction(ctx context.Context, tbl *table.Table, group table.CompactionTaskGroup, targetBytes int64, layout ...string) (table.CompactionGroupResult, error) {
	writer, err := compactionLayoutTable(tbl, layout...)
	if err != nil {
		return table.CompactionGroupResult{}, err
	}
	batchRows := compactionBatchRows
	if len(layout) > 0 && layout[0] == PostingDataLayoutV1 {
		batchRows = postingCompactionBatchRows
	}
	if len(layout) > 0 && layout[0] == OccurrenceDataLayoutV1 {
		batchRows = occurrenceCompactionBatchRows
	}
	return table.ExecuteCompactionGroup(ctx, writer, group,
		table.WithCompactionTargetFileSize(targetBytes),
		table.WithCompactionScanConcurrency(2),
		table.WithCompactionArrowBatchSize(batchRows),
		table.WithCompactionRecordBatchBufferSize(1),
	)
}
