package lakerecords

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/twmb/murmur3"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const (
	fieldValueGroupMaxUnits   = 128
	fieldValueGroupMaxRecords = 1_000_000
	fieldValueGroupMaxBytes   = 256 << 20
)

type fieldValueGroupStream func(context.Context, schemacatalog.SourceUnit, func(fieldValueBulkRecord) error) error

// fieldValuePostingSpool keeps the streaming extraction pass bounded without
// sacrificing large posting row groups. Holding one buffered Parquet writer per
// posting bucket retains a complete row group in every writer; 32 buckets at
// 65,536 rows consumed almost the entire 2-GiB worker before reader/server
// overhead. The spool contains only rebuildable, operation-local posting rows.
// Once extraction finishes, buckets are converted to final Parquet one at a
// time, so peak row-group memory is independent of the posting bucket count.
type fieldValuePostingSpool struct {
	path   string
	file   *os.File
	writer *bufio.Writer
	rows   int64
	done   bool
}

func newFieldValuePostingSpool(dir string, bucket int32) (*fieldValuePostingSpool, error) {
	file, err := os.CreateTemp(dir, fmt.Sprintf(".postings-b%04d-spool-*", bucket))
	if err != nil {
		return nil, err
	}
	return &fieldValuePostingSpool{path: file.Name(), file: file, writer: bufio.NewWriterSize(file, 64<<10)}, nil
}

func writeFieldValueSpoolString(w *bufio.Writer, value string) error {
	var size [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(size[:], uint64(len(value)))
	if _, err := w.Write(size[:n]); err != nil {
		return err
	}
	_, err := w.WriteString(value)
	return err
}

func (s *fieldValuePostingSpool) append(posting fieldValuePostingRow) error {
	if s == nil || s.done || posting.RecordRevision < 1 || posting.Occurrences < 1 {
		return fieldvalue.ErrInvalid
	}
	for _, value := range []string{posting.FieldID, posting.RecordID, posting.Type, posting.ValueDigest} {
		if err := writeFieldValueSpoolString(s.writer, value); err != nil {
			return err
		}
	}
	var number [binary.MaxVarintLen64]byte
	n := binary.PutVarint(number[:], posting.RecordRevision)
	if _, err := s.writer.Write(number[:n]); err != nil {
		return err
	}
	n = binary.PutVarint(number[:], posting.Occurrences)
	if _, err := s.writer.Write(number[:n]); err != nil {
		return err
	}
	s.rows++
	return nil
}

func (s *fieldValuePostingSpool) closeWriter() error {
	if s == nil || s.done {
		return fieldvalue.ErrInvalid
	}
	if err := s.writer.Flush(); err != nil {
		return err
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	s.writer = nil
	s.file = nil
	return nil
}

func (s *fieldValuePostingSpool) abort() {
	if s == nil || s.done {
		return
	}
	s.done = true
	if s.writer != nil {
		_ = s.writer.Flush()
	}
	if s.file != nil {
		_ = s.file.Close()
	}
	_ = os.Remove(s.path)
}

func readFieldValueSpoolString(r *bufio.Reader) (string, error) {
	size, err := binary.ReadUvarint(r)
	if err != nil {
		return "", err
	}
	if size > 1<<20 {
		return "", fieldvalue.ErrInvalid
	}
	value := make([]byte, int(size))
	if _, err = io.ReadFull(r, value); err != nil {
		return "", err
	}
	return string(value), nil
}

func (s *fieldValuePostingSpool) replay(ctx context.Context, sink *fieldValueParquetSink, scope fieldvalue.Scope, digestKeyID string) error {
	if s == nil || s.done || s.file != nil || sink == nil || !scope.Valid() || digestKeyID == "" {
		return fieldvalue.ErrInvalid
	}
	file, err := os.Open(s.path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64<<10)
	for i := int64(0); i < s.rows; i++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		values := [4]string{}
		for j := range values {
			if values[j], err = readFieldValueSpoolString(reader); err != nil {
				return err
			}
		}
		revision, readErr := binary.ReadVarint(reader)
		if readErr != nil {
			return readErr
		}
		occurrences, readErr := binary.ReadVarint(reader)
		if readErr != nil || revision < 1 || occurrences < 1 {
			return errors.Join(fieldvalue.ErrInvalid, readErr)
		}
		if err = appendFieldValuePosting(sink, fieldValuePostingRow{Scope: scope, FieldID: values[0], RecordID: values[1],
			Type: values[2], ValueDigest: values[3], DigestKeyID: digestKeyID, RecordRevision: revision, Occurrences: occurrences}); err != nil {
			return err
		}
	}
	if _, err = reader.ReadByte(); !errors.Is(err, io.EOF) {
		if err == nil {
			err = fieldvalue.ErrInvalid
		}
		return err
	}
	return nil
}

func (s *fieldValuePostingSpool) remove() error {
	if s == nil || s.done || s.file != nil {
		return fieldvalue.ErrInvalid
	}
	err := os.Remove(s.path)
	if err == nil {
		s.done = true
	}
	return err
}

func icebergStringBucket(value string, buckets int) int32 {
	return int32(murmur3.Sum32([]byte(value))&math.MaxInt32) % int32(buckets)
}

// prepareFieldValueGroupPlan writes final Iceberg-partition-conforming files.
// Every output file contains exactly one native bucket, so the publisher can
// register immutable Parquet without reading or rewriting the growing table.
func prepareFieldValueGroupPlan(ctx context.Context, outputDir, namespace string, summary jsonprofile.Summary,
	signatures []jsonprofile.DiscoverySignature, source fieldvalue.SourceCut, units []schemacatalog.SourceUnit,
	extractor fieldvalue.Extractor, occurrenceBuckets int, options FieldValueBulkOptions,
	stream fieldValueGroupStream) (plan FieldValueBulkPlan, resultErr error) {
	if outputDir == "" || !identifier.MatchString(namespace) || !source.Valid() || len(units) == 0 || len(units) > fieldValueGroupMaxUnits ||
		extractor.DigestKeyID == "" || len(extractor.DigestKey) < 32 || occurrenceBuckets < 1 || occurrenceBuckets > 1024 || stream == nil {
		return plan, fieldvalue.ErrInvalid
	}
	options, err := normalizeFieldValueBulkOptions(options)
	if err != nil {
		return plan, err
	}
	started := time.Now()
	phase := FieldValuePhaseEvent{Phase: "group_stage", Units: len(units)}
	var streamElapsed, callbackElapsed time.Duration
	defer func() {
		phase.Success = resultErr == nil
		phase.Elapsed = time.Since(started)
		phase.SourceRecords = plan.SourceRecords
		phase.IndexedRecords = plan.IndexedRecords
		phase.OccurrenceRows = plan.OccurrenceRows
		phase.PostingRows = plan.PostingRows
		phase.OutputFiles = len(plan.OccurrenceFiles) + len(plan.PostingFiles)
		for _, file := range plan.OccurrenceFiles {
			phase.OutputBytes += file.FileBytes
		}
		for _, file := range plan.PostingFiles {
			phase.OutputBytes += file.FileBytes
		}
		phase.SourceReadElapsed = streamElapsed - callbackElapsed
		if phase.SourceReadElapsed < 0 {
			phase.SourceReadElapsed = 0
		}
		observeFieldValuePhase(ctx, phase)
	}()
	catalog, err := fieldvalue.CatalogFromDiscovery(namespace, summary, signatures)
	if err != nil {
		return plan, withBackgroundStage("field_value_group_catalog", err)
	}
	if err = os.Mkdir(outputDir, 0o755); err != nil {
		return plan, fmt.Errorf("field-value group output directory must be new: %w", err)
	}
	complete := false
	defer func() {
		if !complete {
			resultErr = errors.Join(resultErr, os.RemoveAll(outputDir))
		}
	}()
	selected := make([]string, 0, len(catalog.Fields))
	for _, spec := range catalog.Fields {
		selected = append(selected, spec.ID)
	}
	sort.Strings(selected)
	unitIdentity := make([][2]string, len(units))
	var declaredRecords, declaredBytes int64
	for i, unit := range units {
		if unit.ID == "" || unit.Version == "" || unit.MaxRecords < 0 || unit.MaxBytes < 0 || i > 0 && units[i-1].ID >= unit.ID {
			return plan, withBackgroundStage("field_value_group_unit_descriptor", fieldvalue.ErrInvalid)
		}
		if i > 0 && (declaredRecords+unit.MaxRecords > fieldValueGroupMaxRecords ||
			unit.MaxBytes > 0 && declaredBytes+unit.MaxBytes > fieldValueGroupMaxBytes) {
			return plan, withBackgroundStage("field_value_group_physical_bound", fieldvalue.ErrInvalid)
		}
		declaredRecords += unit.MaxRecords
		declaredBytes += unit.MaxBytes
		unitIdentity[i] = [2]string{unit.ID, unit.Version}
	}
	phase.DeclaredSourceRecords = declaredRecords
	phase.DeclaredSourceBytes = declaredBytes
	unitWire, _ := json.Marshal(struct {
		Version string
		Units   [][2]string
		Job     string `json:",omitempty"`
		Ordered bool   `json:",omitempty"`
	}{fieldValueBulkSourceGroup, unitIdentity, options.groupJob, options.orderParents})
	groupDigest := sha256.Sum256(unitWire)
	digest := hex.EncodeToString(groupDigest[:])
	postingBuckets := min(occurrenceBuckets*2, 1024)
	plan = FieldValueBulkPlan{Version: fieldValueBulkPlanVersion, BuildKind: fieldValueBulkSourceGroup,
		Scope: catalog.Scope, Source: source, SchemaSource: catalog.Source, SourceManifestDigest: digest,
		DigestKeyID: extractor.DigestKeyID, RetainValues: extractor.RetainValues, SelectedFieldIDs: selected,
		OccurrenceBuckets: occurrenceBuckets, PostingBuckets: postingBuckets}
	plan.Operation = fieldValueBulkOperation(digest, catalog, source, extractor.DigestKeyID, extractor.RetainValues)

	occurrenceSinks := map[int32]*fieldValueParquetSink{}
	postingSpools := map[int32]*fieldValuePostingSpool{}
	abort := func() {
		for _, sink := range occurrenceSinks {
			sink.abort()
		}
		for _, spool := range postingSpools {
			spool.abort()
		}
	}
	newOccurrenceSink := func(bucket int32) (*fieldValueParquetSink, error) {
		name := fmt.Sprintf("occurrences-b%04d.parquet", bucket)
		return newFieldValueOccurrenceSink(filepath.Join(outputDir, name), options.BatchRows)
	}
	emit := func(raw fieldValueBulkRecord) error {
		extractStarted := time.Now()
		occurrences, extractErr := extractor.ExtractSelected(catalog, fieldvalue.Record{Scope: catalog.Scope, ID: raw.ID,
			Revision: raw.Revision, ContentProof: raw.Proof, Source: source, JSON: raw.Raw})
		phase.ExtractElapsed += time.Since(extractStarted)
		if extractErr != nil {
			return withBackgroundStage("field_value_group_extract", extractErr)
		}
		occurrenceStarted := time.Now()
		for _, occurrence := range occurrences {
			bucket := icebergStringBucket(occurrence.FieldID, occurrenceBuckets)
			sink := occurrenceSinks[bucket]
			if sink == nil {
				sink, extractErr = newOccurrenceSink(bucket)
				if extractErr != nil {
					return extractErr
				}
				occurrenceSinks[bucket] = sink
			}
			if extractErr = appendFieldValueOccurrence(sink, occurrence); extractErr != nil {
				return withBackgroundStage("field_value_group_occurrence_append", extractErr)
			}
		}
		phase.OccurrenceWriteElapsed += time.Since(occurrenceStarted)
		postingStarted := time.Now()
		batch := fieldvalue.WriteBatch{Scope: catalog.Scope, Source: source, Records: []fieldvalue.RecordMutation{{
			RecordID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Occurrences: occurrences}}}
		for _, posting := range fieldValuePostingRows(batch) {
			bucket := icebergStringBucket(posting.ValueDigest, postingBuckets)
			spool := postingSpools[bucket]
			if spool == nil {
				spool, extractErr = newFieldValuePostingSpool(outputDir, bucket)
				if extractErr != nil {
					return extractErr
				}
				postingSpools[bucket] = spool
			}
			if extractErr = spool.append(posting); extractErr != nil {
				return withBackgroundStage("field_value_group_posting_append", extractErr)
			}
		}
		phase.PostingWriteElapsed += time.Since(postingStarted)
		return nil
	}
	var run *fieldParentRun
	if options.orderParents {
		file, e := os.CreateTemp(outputDir, ".parents-*")
		if e != nil {
			return plan, e
		}
		run = &fieldParentRun{file: file, out: bufio.NewWriterSize(file, 256<<10), index: make([]fieldParentOffset, 0, min(declaredRecords, fieldValueGroupMaxRecords))}
		defer func() { resultErr = errors.Join(resultErr, run.close()) }()
	}
	for _, unit := range units {
		if err = ctx.Err(); err != nil {
			abort()
			return plan, err
		}
		evidence := FieldValueBulkUnit{ID: unit.ID, Version: unit.Version}
		streamStarted := time.Now()
		err = stream(ctx, unit, func(raw fieldValueBulkRecord) error {
			callbackStarted := time.Now()
			defer func() { callbackElapsed += time.Since(callbackStarted) }()
			evidence.SourceRecords++
			plan.SourceRecords++
			if raw.Deleted {
				return nil
			}
			evidence.IndexedRecords++
			plan.IndexedRecords++
			if run != nil {
				return run.add(ctx, raw, emit)
			}
			return emit(raw)
		})
		streamElapsed += time.Since(streamStarted)
		if err != nil {
			abort()
			return plan, withBackgroundStage("field_value_group_unit_stream", err)
		}
		if evidence.IndexedRecords != evidence.SourceRecords {
			abort()
			return plan, withBackgroundStage("field_value_group_unit_population", fieldvalue.ErrInvalid)
		}
		plan.Units = append(plan.Units, evidence)
	}
	if run != nil {
		if err = run.flush(ctx, emit); err != nil {
			abort()
			return plan, withBackgroundStage("field_value_parent_order", err)
		}
	}
	finish := func(sinks map[int32]*fieldValueParquetSink) ([]FieldValueBulkFile, int64, error) {
		buckets := make([]int, 0, len(sinks))
		for bucket := range sinks {
			buckets = append(buckets, int(bucket))
		}
		sort.Ints(buckets)
		files := make([]FieldValueBulkFile, 0, len(buckets))
		var rows int64
		for _, rawBucket := range buckets {
			bucket := int32(rawBucket)
			file, finishErr := sinks[bucket].finish()
			if finishErr != nil {
				return nil, 0, finishErr
			}
			file.Bucket = new(int32)
			*file.Bucket = bucket
			files = append(files, file)
			rows += file.Rows
		}
		return files, rows, nil
	}
	finishStarted := time.Now()
	plan.OccurrenceFiles, plan.OccurrenceRows, err = finish(occurrenceSinks)
	phase.FinishElapsed += time.Since(finishStarted)
	if err != nil {
		abort()
		return plan, err
	}
	finishStarted = time.Now()
	postingBucketIDs := make([]int, 0, len(postingSpools))
	for bucket := range postingSpools {
		postingBucketIDs = append(postingBucketIDs, int(bucket))
	}
	sort.Ints(postingBucketIDs)
	for _, rawBucket := range postingBucketIDs {
		bucket := int32(rawBucket)
		spool := postingSpools[bucket]
		if err = spool.closeWriter(); err != nil {
			abort()
			return plan, err
		}
		name := fmt.Sprintf("postings-b%04d.parquet", bucket)
		var sink *fieldValueParquetSink
		rowGroupRows := max(options.BatchRows, fieldValuePostingRowGroupRows)
		// The finished spool gives an exact population bound. A one-row file
		// must not carry a 65,536-value Bloom filter. Keep one fixed filter per
		// group (not Arrow's memory-heavy adaptive candidates); full groups keep
		// the original bound and false-positive target. Rows and operation identity
		// are unchanged, and existing immutable staged plans still replay as-is.
		sink, err = newFieldValueParquetSink(filepath.Join(outputDir, name), fieldValuePostingArrowSchema(), options.BatchRows,
			rowGroupRows, compress.Codecs.Zstd, true, true,
			parquet.WithBloomFilterNDVFor("value_digest", min(spool.rows, int64(rowGroupRows))))
		if err == nil {
			err = spool.replay(ctx, sink, catalog.Scope, extractor.DigestKeyID)
		}
		if err != nil {
			if sink != nil {
				sink.abort()
			}
			abort()
			return plan, withBackgroundStage("field_value_group_posting_replay", err)
		}
		var file FieldValueBulkFile
		file, err = sink.finish()
		if err != nil {
			abort()
			return plan, err
		}
		file.Bucket = new(int32)
		*file.Bucket = bucket
		plan.PostingFiles = append(plan.PostingFiles, file)
		plan.PostingRows += file.Rows
		if file.Rows != spool.rows {
			abort()
			return plan, fieldvalue.ErrInvalid
		}
		if err = spool.remove(); err != nil {
			abort()
			return plan, err
		}
	}
	phase.FinishElapsed += time.Since(finishStarted)
	if err != nil {
		abort()
		return plan, err
	}
	wire, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return plan, err
	}
	if err = writeFieldValueBulkManifest(outputDir, append(wire, '\n')); err != nil {
		return plan, err
	}
	complete = true
	return plan, nil
}
