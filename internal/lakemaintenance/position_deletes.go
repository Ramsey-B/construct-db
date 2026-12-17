package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const deleteRowsLimit = 10000
const deletePathID = 2147483546
const deletePositionID = 2147483545

type positionDelete struct {
	Path     string
	Position int64
}

// Consolidation does NOT infer that a path is dead. Every input tuple survives,
// including duplicates and references to files outside the planned data tasks.
func selectPositionDeletes(tasks []table.FileScanTask, s BucketScope, spec iceberg.PartitionSpec, b Budgets) ([]iceberg.DataFile, error) {
	unique := map[string]iceberg.DataFile{}
	for _, t := range tasks {
		for _, d := range t.DeleteFiles {
			unique[d.FilePath()] = d
		}
	}
	if len(unique) < 32 {
		return nil, nil
	}
	paths := make([]string, 0, len(unique))
	for p := range unique {
		paths = append(paths, p)
	}
	// Validate every candidate before selection; skipping an oversized file must
	// never conceal an unsupported format or a foreign partition.
	for _, p := range paths {
		d := unique[p]
		if d.ContentType() != iceberg.EntryContentPosDeletes || table.IsDeletionVector(d) || s.checkFile(d, spec) != nil || !strings.EqualFold(string(d.FileFormat()), "parquet") || d.Count() < 0 || d.FileSizeBytes() <= 0 {
			return nil, errors.New("unqualified position-delete input")
		}
	}
	// Smallest row populations first maximize file reduction under the fixed
	// tuple bound. A large previous output cannot strand later small inputs.
	sort.Slice(paths, func(i, j int) bool {
		a, b := unique[paths[i]], unique[paths[j]]
		if a.Count() != b.Count() {
			return a.Count() < b.Count()
		}
		if a.FileSizeBytes() != b.FileSizeBytes() {
			return a.FileSizeBytes() < b.FileSizeBytes()
		}
		return paths[i] < paths[j]
	})
	var files []iceberg.DataFile
	var size, rows int64
	for _, p := range paths {
		d := unique[p]
		if len(files) == b.DeleteFiles {
			break
		}
		if d.Count() > deleteRowsLimit-rows || d.FileSizeBytes() > b.InputBytes-size {
			continue
		}
		size += d.FileSizeBytes()
		rows += d.Count()
		files = append(files, d)
	}
	if len(files) < 2 {
		return nil, ErrBudget
	}
	return files, nil
}

func readPositionDeletes(ctx context.Context, fs iceio.IO, files []iceberg.DataFile) ([]positionDelete, error) {
	var out []positionDelete
	var pathBytes int
	for _, d := range files {
		if d.Count() > int64(deleteRowsLimit-len(out)) {
			return nil, ErrBudget
		}
		f, e := fs.Open(d.FilePath())
		if e != nil {
			return nil, e
		}
		pr, e := file.NewParquetReader(f)
		if e != nil {
			f.Close()
			return nil, e
		}
		if pr.NumRows() != d.Count() {
			pr.Close()
			return nil, errors.New("delete row count differs from manifest")
		}
		ar, e := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
		if e != nil {
			pr.Close()
			return nil, e
		}
		rr, e := ar.GetRecordReader(ctx, nil, nil)
		if e != nil {
			pr.Close()
			return nil, e
		}
		before := len(out)
		for rr.Next() {
			rec := rr.RecordBatch()
			if rec.NumCols() != 2 || rec.Schema().Field(0).Name != "file_path" || rec.Schema().Field(1).Name != "pos" {
				e = errors.New("unexpected position-delete schema")
				break
			}
			paths, ok := rec.Column(0).(*array.String)
			pos, ok2 := rec.Column(1).(*array.Int64)
			if !ok || !ok2 || paths.NullN() != 0 || pos.NullN() != 0 {
				e = errors.New("invalid or null position-delete values")
				break
			}
			for i := 0; i < paths.Len(); i++ {
				p := paths.Value(i)
				if p == "" || pos.Value(i) < 0 {
					e = errors.New("invalid position-delete tuple")
					break
				}
				pathBytes += len(p)
				if len(out) >= deleteRowsLimit || pathBytes > 8<<20 {
					e = ErrBudget
					break
				}
				out = append(out, positionDelete{strings.Clone(p), pos.Value(i)})
			}
			if e != nil {
				break
			}
		}
		if e == nil {
			e = rr.Err()
		}
		rr.Release()
		closeErr := pr.Close()
		if e != nil {
			return nil, e
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if len(out)-before != int(d.Count()) {
			return nil, errors.New("incomplete position-delete read")
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Path != out[j].Path {
			return out[i].Path < out[j].Path
		}
		return out[i].Position < out[j].Position
	})
	return out, nil
}

type deleteWriter struct {
	iceio.FileWriter
	bytes int64
}

func (w *deleteWriter) Write(p []byte) (int, error) {
	n, e := w.FileWriter.Write(p)
	w.bytes += int64(n)
	return n, e
}

func (w *deleteWriter) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{w}, r)
}

func writePositionDeletes(ctx context.Context, fs iceio.WriteFileIO, tbl *table.Table, s BucketScope, rows []positionDelete) (iceberg.DataFile, error) {
	if len(rows) == 0 {
		return nil, errors.New("empty position-delete consolidation")
	}
	md := func(id int) arrow.Metadata {
		return arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{fmt.Sprint(id)})
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "file_path", Type: arrow.BinaryTypes.String, Metadata: md(deletePathID)}, {Name: "pos", Type: arrow.PrimitiveTypes.Int64, Metadata: md(deletePositionID)}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for _, r := range rows {
		builder.Field(0).(*array.StringBuilder).Append(r.Path)
		builder.Field(1).(*array.Int64Builder).Append(r.Position)
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	name := strings.TrimSuffix(tbl.Location(), "/") + "/data/" + uuid.NewString() + "-positions.parquet"
	dest, e := fs.Create(name)
	if e != nil {
		return nil, e
	}
	w := &deleteWriter{FileWriter: dest}
	fw, e := pqarrow.NewFileWriter(schema, w, nil, pqarrow.DefaultWriterProps())
	if e != nil {
		dest.Close()
		return nil, e
	}
	e = fw.Write(record)
	e = errors.Join(e, fw.Close(), w.Close(), ctx.Err())
	if e != nil {
		return nil, e
	}
	count := int64(len(rows))
	spec := tbl.Spec()
	df, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, name, iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: s.Bucket}, nil, nil, count, w.bytes)
	if e != nil {
		return nil, e
	}
	return df.ValueCounts(map[int]int64{deletePathID: count, deletePositionID: count}).NullValueCounts(map[int]int64{deletePathID: 0, deletePositionID: 0}).LowerBoundValues(map[int][]byte{deletePathID: []byte(rows[0].Path)}).UpperBoundValues(map[int][]byte{deletePathID: []byte(rows[len(rows)-1].Path)}).Build(), nil
}

func consolidatePositionDeletes(ctx context.Context, tbl *table.Table, s *BucketScope, b *budget, files []iceberg.DataFile, out *Result) error {
	fs, e := tbl.FS(ctx)
	if e != nil {
		return e
	}
	wfs, ok := fs.(iceio.WriteFileIO)
	if !ok {
		return errors.New("delete rewrite requires writable IO")
	}
	b.mu.Lock()
	if b.payloads == nil {
		b.payloads = map[string]bool{}
	}
	for _, f := range files {
		b.payloads[f.FilePath()] = true
	}
	b.mu.Unlock()
	stage := b.snapshot()
	rows, e := readPositionDeletes(ctx, fs, files)
	if e != nil {
		out.RewriteIO = ioDelta(stage, b.snapshot())
		return e
	}
	added, e := writePositionDeletes(ctx, wfs, tbl, *s, rows)
	rewriting := true
	defer func() {
		if rewriting {
			out.RewriteIO = ioDelta(stage, b.snapshot())
		}
	}()
	if e != nil {
		return e
	}
	b.mu.Lock()
	b.payloads[added.FilePath()] = true
	b.mu.Unlock()
	checked, e := readPositionDeletes(ctx, fs, []iceberg.DataFile{added})
	if e != nil {
		return e
	}
	if !slices.Equal(rows, checked) {
		return errors.New("position-delete output differs from exact input multiset")
	}
	out.RewriteIO = ioDelta(stage, b.snapshot())
	rewriting = false
	stage = b.snapshot()
	defer func() { out.CommitIO = ioDelta(stage, b.snapshot()) }()
	tx := tbl.NewTransaction()
	if e = scopePositionDeleteRewrite(ctx, tx, s, files, added, iceberg.Properties{operationProperty: out.Operation, scopeProperty: out.Scope, dataLayoutProperty: out.DataLayout, "jsonstorage.maintenance.subaction": "position-deletes", recordIdentityProperty: recordIdentityVersion, recordContentProperty: recordContentVersion}); e != nil {
		return e
	}
	if _, e = tx.Commit(ctx); e != nil {
		return e
	}
	out.RemovedDeleteFiles = len(files)
	out.AddedDeleteFiles = 1
	for _, f := range files {
		out.InputBytes += f.FileSizeBytes()
	}
	out.OutputBytes = added.FileSizeBytes()
	return nil
}

var _ io.Writer = (*deleteWriter)(nil)

// The posting table uses a single digest bucket. Reject other specs or mixed
// partitions; this fallback must never broaden the deletion rewrite scope.
func postingDeleteScope(tasks []table.FileScanTask, spec iceberg.PartitionSpec, snapshot int64) (BucketScope, error) {
	var s BucketScope
	if len(tasks) == 0 || snapshot <= 0 || spec.NumFields() != 1 {
		return s, ErrConflict
	}
	b, ok := spec.Field(0).Transform.(iceberg.BucketTransform)
	if !ok {
		return s, ErrConflict
	}
	value, ok := tasks[0].File.Partition()[spec.Field(0).FieldID].(int32)
	if !ok || value < 0 || int(value) >= b.NumBuckets {
		return s, ErrConflict
	}
	s = BucketScope{Snapshot: snapshot, SpecID: spec.ID(), Bucket: value}
	for _, t := range tasks {
		if e := s.checkFile(t.File, spec); e != nil {
			return s, e
		}
		for _, d := range t.DeleteFiles {
			if e := s.checkFile(d, spec); e != nil {
				return s, e
			}
		}
	}
	return s, nil
}
