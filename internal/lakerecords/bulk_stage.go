package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"jsonstorage/internal/jsonprofile"
)

// BulkInput is the engine-neutral current-record contract accepted by the bulk
// materializer. Import planning (partitioning, latest-version selection and
// restart checkpoints) happens before this boundary. The writer deliberately
// requires sorted, unique IDs so duplicate current records cannot cross a
// bounded-memory segment unnoticed.
type BulkInput struct {
	RecordID    string
	Revision    int64
	OperationID string
	Deleted     bool
	Raw         []byte
	// RawValidated is set only by internal source adapters that have already
	// proved valid UTF-8 JSON while decoding the source object.
	RawValidated bool
}

// BulkSource streams one already-sorted segment. It must stop when yield returns
// an error. This push form lets bucket readers decode directly into Arrow batches
// without a goroutine, an unbounded channel or unpacking source objects to disk.
type BulkSource func(context.Context, func(BulkInput) error) error

type BulkSegmentOptions struct {
	// BatchRows bounds live Arrow memory and is also the Parquet row-group size.
	// It is a resource knob, not a collection or import size limit.
	BatchRows int
	Limits    jsonprofile.Limits
}

type BulkSegment struct {
	Path         string `json:"path"`
	Rows         int64  `json:"rows"`
	RawBytes     int64  `json:"raw_bytes"`
	ProfileBytes int64  `json:"profile_bytes"`
	FileBytes    int64  `json:"file_bytes"`
	SHA256       string `json:"sha256"`
}

const defaultBulkBatchRows = 8192
const bulkBatchPayloadBytes = 2 * jsonprofile.MaxRecordBytes

func normalizeBulkSegmentOptions(o BulkSegmentOptions) (BulkSegmentOptions, error) {
	if o.BatchRows == 0 {
		o.BatchRows = defaultBulkBatchRows
	}
	if o.BatchRows < 1 || o.BatchRows > 131072 {
		return o, errors.New("bulk batch rows must be between 1 and 131072")
	}
	if o.Limits == (jsonprofile.Limits{}) {
		o.Limits = jsonprofile.DefaultLimits()
	}
	return o, nil
}

func bulkArrowSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "tenant_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "collection_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "record_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "revision", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "operation_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "deleted", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
		{Name: "raw_bytes", Type: arrow.BinaryTypes.Binary, Nullable: false},
		{Name: "content_hash", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "profile_json", Type: arrow.BinaryTypes.Binary, Nullable: false},
		{Name: "projection_complete", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
	}, nil)
}

type hashingWriter struct {
	w io.Writer
	h hash.Hash
	n int64
}

func (w *hashingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if n > 0 {
		_, _ = w.h.Write(p[:n])
		w.n += int64(n)
	}
	return n, err
}

// WriteBulkSegment atomically materializes one bounded-memory Parquet segment
// with the exact base columns read by Store and Query. It does not publish or
// mutate an Iceberg table: a completed immutable segment is the restartable
// handoff to the V1 commit authority.
func WriteBulkSegment(ctx context.Context, destination string, collection jsonprofile.Collection, source BulkSource, options BulkSegmentOptions) (result BulkSegment, resultErr error) {
	if err := collection.Validate(); err != nil {
		return result, err
	}
	if source == nil || destination == "" {
		return result, errors.New("bulk source and destination are required")
	}
	options, err := normalizeBulkSegmentOptions(options)
	if err != nil {
		return result, err
	}
	dir := filepath.Dir(destination)
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return result, err
	}
	if _, err = os.Stat(destination); err == nil {
		return result, errors.New("bulk segment destination already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(destination)+".partial-*")
	if err != nil {
		return result, err
	}
	tmpName := tmp.Name()
	finished := false
	defer func() {
		if !finished {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	hw := &hashingWriter{w: tmp, h: sha256.New()}
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithMaxRowGroupLength(int64(options.BatchRows)),
	)
	fw, err := pqarrow.NewFileWriter(bulkArrowSchema(), hw, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return result, err
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, bulkArrowSchema())
	defer builder.Release()
	batchRows, batchBytes := 0, 0
	flush := func() error {
		if batchRows == 0 {
			return nil
		}
		record := builder.NewRecordBatch()
		defer record.Release()
		if record.NumRows() != int64(batchRows) {
			return errors.New("Arrow batch row count mismatch")
		}
		if err := fw.Write(record); err != nil {
			return err
		}
		batchRows, batchBytes = 0, 0
		return nil
	}
	lastID := ""
	err = source(ctx, func(input BulkInput) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if input.Revision < 1 {
			return errors.New("bulk revision must be positive")
		}
		m := Mutation{Key: jsonprofile.RecordKey{Collection: collection, RecordID: input.RecordID}, OperationID: input.OperationID, ExpectedRevision: input.Revision - 1, Delete: input.Deleted, Raw: input.Raw}
		// Keep bulk and ordinary raw/identity limits identical.
		validator := Store{limits: options.Limits}
		if err := validator.validateMutation(m, input.RawValidated); err != nil {
			return err
		}
		if lastID != "" && strings.Compare(lastID, input.RecordID) >= 0 {
			return errors.New("bulk segment record IDs must be strictly increasing")
		}
		lastID = strings.Clone(input.RecordID)
		var profile []byte
		if !input.Deleted {
			profile, err = recordEvidence(input.Raw, jsonprofile.Source{Collection: collection, Slice: input.RecordID, Snapshot: fmt.Sprint(input.Revision)}, options.Limits)
			if err != nil {
				return err
			}
		}
		rowBytes := len(input.Raw) + len(profile) + len(input.RecordID) + len(input.OperationID) +
			len(collection.TenantID) + len(collection.CollectionID) + 80
		if batchRows > 0 && batchBytes+rowBytes > bulkBatchPayloadBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		digest := sha256.Sum256(input.Raw)
		builder.Field(0).(*array.StringBuilder).Append(collection.TenantID)
		builder.Field(1).(*array.StringBuilder).Append(collection.CollectionID)
		builder.Field(2).(*array.StringBuilder).Append(input.RecordID)
		builder.Field(3).(*array.Int64Builder).Append(input.Revision)
		builder.Field(4).(*array.StringBuilder).Append(input.OperationID)
		builder.Field(5).(*array.BooleanBuilder).Append(input.Deleted)
		builder.Field(6).(*array.BinaryBuilder).Append(input.Raw)
		builder.Field(7).(*array.StringBuilder).Append(hex.EncodeToString(digest[:]))
		builder.Field(8).(*array.BinaryBuilder).Append(profile)
		builder.Field(9).(*array.BooleanBuilder).Append(false)
		result.Rows++
		result.RawBytes += int64(len(input.Raw))
		result.ProfileBytes += int64(len(profile))
		batchRows++
		batchBytes += rowBytes
		if batchRows == options.BatchRows {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil && result.Rows == 0 {
		err = errors.New("bulk segment cannot be empty")
	}
	if err == nil {
		err = fw.Close()
	} else {
		_ = fw.Close()
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return result, err
	}
	if err = os.Rename(tmpName, destination); err != nil {
		return result, err
	}
	finished = true
	result.Path = destination
	result.FileBytes = hw.n
	result.SHA256 = hex.EncodeToString(hw.h.Sum(nil))
	return result, nil
}
