package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// verifyProjectionOrder reads physical Parquet order, not a SQL result order.
// Strict lexicographic increase proves both ordering and uniqueness of the full
// key. Keep only a bounded batch and the previous key, including across row-group
// boundaries. A second global sort/hash aggregate would consume spill proportional
// to the entire output merely to verify an already sorted projection.
func verifyProjectionOrder(ctx context.Context, path string, keys []string) (int64, error) {
	return verifyProjectionOrderWithEmpty(ctx, path, keys, false)
}

func verifyProjectionOrderWithEmpty(ctx context.Context, path string, keys []string, allowEmpty bool) (int64, error) {
	if len(keys) == 0 {
		return 0, ErrEvidence
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	input, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	reader, err := parquetfile.NewParquetReader(input)
	if err != nil {
		input.Close()
		return 0, err
	}
	defer reader.Close()
	columns := make([]int, len(keys))
	for i, key := range keys {
		columns[i] = reader.MetaData().Schema.ColumnIndexByName(key)
		if columns[i] < 0 {
			return 0, fmt.Errorf("%w: projection key column missing", ErrEvidence)
		}
	}
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: 4096}, memory.DefaultAllocator)
	if err != nil {
		return 0, err
	}
	records, err := arrowReader.GetRecordReader(ctx, columns, nil)
	if err != nil {
		return 0, err
	}
	defer records.Release()
	var rows int64
	previous := make([]string, len(keys))
	values := make([]*array.String, len(keys))
	for records.Next() {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		batch := records.RecordBatch()
		// The Arrow reader may return selected columns in file-schema order.
		// Resolve names, never assume caller selection order was preserved.
		for i, key := range keys {
			indices := batch.Schema().FieldIndices(key)
			if len(indices) != 1 {
				return 0, ErrEvidence
			}
			column, ok := batch.Column(indices[0]).(*array.String)
			if !ok || column.NullN() != 0 {
				return 0, fmt.Errorf("%w: projection keys must be non-null strings", ErrEvidence)
			}
			values[i] = column
		}
		for row := 0; row < int(batch.NumRows()); row++ {
			comparison := 0
			for i, column := range values {
				if comparison == 0 {
					comparison = strings.Compare(previous[i], column.Value(row))
				}
			}
			if rows > 0 && comparison >= 0 {
				return 0, fmt.Errorf("%w: projection keys duplicated or unordered at row %d", ErrEvidence, rows)
			}
			for i, column := range values {
				previous[i] = column.Value(row)
			}
			rows++
		}
		// Arrow strings reference the batch's buffers; copy the last key before
		// Next releases those buffers, rather than retaining all prior batches.
		for i := range previous {
			previous[i] = strings.Clone(previous[i])
		}
	}
	if err = records.Err(); err != nil || (!allowEmpty && rows < 1) || rows != reader.NumRows() {
		return 0, errors.Join(err, ErrEvidence)
	}
	return rows, nil
}
