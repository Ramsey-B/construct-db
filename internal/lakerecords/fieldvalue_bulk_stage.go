package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

const fieldValueBulkPlanVersion = "constructdb-field-value-bulk-plan-v1"

// Nomination can test up to 128 deterministic digests in one scan. A 1% Bloom
// FPP would therefore admit at least one false probe for roughly 72% of unrelated
// row groups. At 1e-5 that bound is about 0.128%. Posting batches stay small for
// bounded extraction memory, while buffered Parquet row groups amortize remote
// Bloom/page requests across eight batches.
const (
	fieldValuePostingBloomFPP     = 0.00001
	fieldValuePostingRowGroupRows = 65536
)

const (
	fieldValueBulkCompletePopulation = "complete_population_v1"
	fieldValueBulkSourceUnit         = "source_unit_v1"
	fieldValueBulkSourceGroup        = "source_group_v3"
)

type FieldValueBulkOptions struct {
	BatchRows    int
	groupJob     string
	orderParents bool
}

type FieldValueBulkFile struct {
	Path      string `json:"path"`
	Rows      int64  `json:"rows"`
	FileBytes int64  `json:"file_bytes"`
	SHA256    string `json:"sha256"`
	Bucket    *int32 `json:"bucket,omitempty"`
}

func (f FieldValueBulkFile) present() bool { return f.Path != "" }

type FieldValueBulkSegment struct {
	SourcePath     string             `json:"source_path"`
	SourceSHA256   string             `json:"source_sha256"`
	SourceRows     int64              `json:"source_rows"`
	IndexedRecords int64              `json:"indexed_records"`
	Occurrences    FieldValueBulkFile `json:"occurrences,omitempty"`
	Postings       FieldValueBulkFile `json:"postings,omitempty"`
}

type FieldValueBulkUnit struct {
	ID             string `json:"id"`
	Version        string `json:"version"`
	SourceRecords  int64  `json:"source_records"`
	IndexedRecords int64  `json:"indexed_records"`
}

// FieldValueBulkPlan is an immutable staging handoff. It binds selected fields,
// digest semantics and every derived row to one verified record manifest and
// one authoritative source cut. It is not coverage: the control plane may
// publish coverage only after both derived tables commit and verify.
type FieldValueBulkPlan struct {
	Version              string                  `json:"version"`
	BuildKind            string                  `json:"build_kind"`
	Operation            string                  `json:"operation"`
	Scope                fieldvalue.Scope        `json:"scope"`
	Source               fieldvalue.SourceCut    `json:"source"`
	SchemaSource         jsonprofile.Source      `json:"schema_source"`
	SourceManifestDigest string                  `json:"source_manifest_digest"`
	DigestKeyID          string                  `json:"digest_key_id"`
	RetainValues         bool                    `json:"retain_values"`
	SelectedFieldIDs     []string                `json:"selected_field_ids"`
	SourceRecords        int64                   `json:"source_records"`
	IndexedRecords       int64                   `json:"indexed_records"`
	OccurrenceRows       int64                   `json:"occurrence_rows"`
	PostingRows          int64                   `json:"posting_rows"`
	Segments             []FieldValueBulkSegment `json:"segments"`
	OccurrenceBuckets    int                     `json:"occurrence_buckets,omitempty"`
	PostingBuckets       int                     `json:"posting_buckets,omitempty"`
	Units                []FieldValueBulkUnit    `json:"units,omitempty"`
	OccurrenceFiles      []FieldValueBulkFile    `json:"occurrence_files,omitempty"`
	PostingFiles         []FieldValueBulkFile    `json:"posting_files,omitempty"`
}

func normalizeFieldValueBulkOptions(options FieldValueBulkOptions) (FieldValueBulkOptions, error) {
	if options.BatchRows == 0 {
		options.BatchRows = 8192
	}
	if options.BatchRows < 1 || options.BatchRows > 131072 {
		return options, errors.New("field-value bulk batch rows must be between 1 and 131072")
	}
	return options, nil
}

func fieldValueBulkOperation(sourceDigest string, catalog fieldvalue.Catalog, source fieldvalue.SourceCut, digestKeyID string, retainValues bool) string {
	fields := make([]string, 0, len(catalog.Fields))
	for _, spec := range catalog.Fields {
		fields = append(fields, spec.ID)
	}
	sort.Strings(fields)
	wire, _ := json.Marshal(struct {
		SourceDigest  string
		Source        fieldvalue.SourceCut
		Schema        jsonprofile.Source
		Fields        []string
		DigestKeyID   string
		RetainValues  bool
		Extraction    string
		Normalization string
	}{sourceDigest, source, catalog.Source, fields, digestKeyID, retainValues, fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion})
	digest := sha256.Sum256(wire)
	return "field_values_" + hex.EncodeToString(digest[:])
}

func fieldValueOccurrenceArrowSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "tenant", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "namespace", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "collection", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "record_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "record_revision", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "content_proof", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "table_uuid", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "source_snapshot", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "value_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "value_digest", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "digest_key_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "canonical_value", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "array_field_lineage", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "array_ordinal_lineage", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "lineage_depth", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "occurrence_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "extraction_version", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "normalization_version", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "known_noise", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
	}, nil)
}

func fieldValuePostingArrowSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "tenant", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "namespace", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "collection", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "field_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "record_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "record_revision", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "value_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "value_digest", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "digest_key_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "occurrence_count", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "extraction_version", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "normalization_version", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
}

type fieldValueParquetSink struct {
	destination string
	tmp         *os.File
	tmpName     string
	hash        *hashingWriter
	writer      *pqarrow.FileWriter
	builder     *array.RecordBuilder
	batchRows   int
	maxBatch    int
	buffered    bool
	rows        int64
	done        bool
}

// Offset indexes let bounded count tasks seek without decoding prior pages.
// Existing unindexed occurrence files remain readable; no rewrite is required.
func newFieldValueOccurrenceSink(destination string, batchRows int) (*fieldValueParquetSink, error) {
	return newFieldValueParquetSink(destination, fieldValueOccurrenceArrowSchema(), batchRows, batchRows, compress.Codecs.Zstd, false, false,
		parquet.WithPageIndexEnabled(true))
}

func newFieldValueParquetSink(destination string, schema *arrow.Schema, batchRows, rowGroupRows int, compression compress.Compression, bloomValueDigest, buffered bool, extra ...parquet.WriterProperty) (*fieldValueParquetSink, error) {
	if batchRows < 1 || rowGroupRows < batchRows {
		return nil, errors.New("invalid field-value Parquet row-group bounds")
	}
	tmp, err := os.CreateTemp(filepath.Dir(destination), "."+filepath.Base(destination)+".partial-*")
	if err != nil {
		return nil, err
	}
	hw := &hashingWriter{w: tmp, h: sha256.New()}
	properties := []parquet.WriterProperty{
		parquet.WithCompression(compression),
		parquet.WithMaxRowGroupLength(int64(rowGroupRows)),
	}
	// Nomination is a point-membership workload over the posting table's
	// tenant-keyed digests. Size one fixed Bloom from the already bounded row-group
	// population. Arrow's adaptive writer retains several candidates per row group;
	// with many bucket writers that broke the 2-GiB worker envelope even though the
	// selected on-disk filter was small. Occurrence files are used for exact
	// downstream measurement and do not need this extra index.
	if bloomValueDigest {
		properties = append(properties,
			parquet.WithBloomFilterEnabledFor("value_digest", true),
			parquet.WithBloomFilterNDVFor("value_digest", int64(rowGroupRows)),
			parquet.WithBloomFilterFPPFor("value_digest", fieldValuePostingBloomFPP),
		)
	}
	props := parquet.NewWriterProperties(append(properties, extra...)...)
	writer, err := pqarrow.NewFileWriter(schema, hw, props, pqarrow.DefaultWriterProps())
	if err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return nil, err
	}
	return &fieldValueParquetSink{destination: destination, tmp: tmp, tmpName: tmp.Name(), hash: hw,
		writer: writer, builder: array.NewRecordBuilder(memory.DefaultAllocator, schema), maxBatch: batchRows, buffered: buffered}, nil
}

func (s *fieldValueParquetSink) appended() error {
	s.batchRows++
	s.rows++
	if s.batchRows < s.maxBatch {
		return nil
	}
	return s.flush()
}

func (s *fieldValueParquetSink) flush() error {
	if s.batchRows == 0 {
		return nil
	}
	record := s.builder.NewRecordBatch()
	defer record.Release()
	if record.NumRows() != int64(s.batchRows) {
		return errors.New("field-value Arrow batch row count mismatch")
	}
	var err error
	if s.buffered {
		err = s.writer.WriteBuffered(record)
	} else {
		err = s.writer.Write(record)
	}
	if err != nil {
		return err
	}
	s.batchRows = 0
	return nil
}

func (s *fieldValueParquetSink) abort() {
	if s == nil || s.done {
		return
	}
	s.done = true
	s.builder.Release()
	_ = s.writer.Close()
	_ = s.tmp.Close()
	_ = os.Remove(s.tmpName)
}

func (s *fieldValueParquetSink) finish() (FieldValueBulkFile, error) {
	var out FieldValueBulkFile
	if err := s.flush(); err != nil {
		s.abort()
		return out, err
	}
	if err := s.writer.Close(); err != nil {
		s.builder.Release()
		_ = s.tmp.Close()
		_ = os.Remove(s.tmpName)
		return out, err
	}
	s.builder.Release()
	if err := s.tmp.Sync(); err != nil {
		_ = s.tmp.Close()
		_ = os.Remove(s.tmpName)
		return out, err
	}
	if err := s.tmp.Close(); err != nil {
		_ = os.Remove(s.tmpName)
		return out, err
	}
	if s.rows == 0 {
		_ = os.Remove(s.tmpName)
		s.done = true
		return out, nil
	}
	if err := os.Rename(s.tmpName, s.destination); err != nil {
		_ = os.Remove(s.tmpName)
		return out, err
	}
	s.done = true
	return FieldValueBulkFile{Path: filepath.Base(s.destination), Rows: s.rows, FileBytes: s.hash.n,
		SHA256: hex.EncodeToString(s.hash.h.Sum(nil))}, nil
}

func appendFieldValueOccurrence(sink *fieldValueParquetSink, occurrence fieldvalue.Occurrence) error {
	fields, ordinals, err := encodeLineage(occurrence)
	if err != nil {
		return err
	}
	b := sink.builder
	for i, value := range []string{occurrence.Tenant, occurrence.Namespace, occurrence.Collection, occurrence.FieldID, occurrence.RecordID} {
		b.Field(i).(*array.StringBuilder).Append(value)
	}
	b.Field(5).(*array.Int64Builder).Append(occurrence.RecordRevision)
	for i, value := range []string{occurrence.ContentProof, occurrence.Origin.TableUUID, occurrence.Origin.Snapshot, occurrence.Type, occurrence.ValueDigest, occurrence.DigestKeyID} {
		b.Field(6 + i).(*array.StringBuilder).Append(value)
	}
	if occurrence.Canonical == nil {
		b.Field(12).(*array.StringBuilder).AppendNull()
	} else {
		b.Field(12).(*array.StringBuilder).Append(*occurrence.Canonical)
	}
	b.Field(13).(*array.StringBuilder).Append(fields)
	b.Field(14).(*array.StringBuilder).Append(ordinals)
	b.Field(15).(*array.Int32Builder).Append(int32(len(occurrence.MemberLineage)))
	b.Field(16).(*array.Int64Builder).Append(occurrence.Count)
	b.Field(17).(*array.StringBuilder).Append(occurrence.Extraction)
	b.Field(18).(*array.StringBuilder).Append(occurrence.Normalization)
	b.Field(19).(*array.BooleanBuilder).Append(occurrence.KnownNoise)
	return sink.appended()
}

func appendFieldValuePosting(sink *fieldValueParquetSink, posting fieldValuePostingRow) error {
	b := sink.builder
	for i, value := range []string{posting.Tenant, posting.Namespace, posting.Collection, posting.FieldID, posting.RecordID} {
		b.Field(i).(*array.StringBuilder).Append(value)
	}
	b.Field(5).(*array.Int64Builder).Append(posting.RecordRevision)
	b.Field(6).(*array.StringBuilder).Append(posting.Type)
	b.Field(7).(*array.StringBuilder).Append(posting.ValueDigest)
	b.Field(8).(*array.StringBuilder).Append(posting.DigestKeyID)
	b.Field(9).(*array.Int64Builder).Append(posting.Occurrences)
	b.Field(10).(*array.StringBuilder).Append(fieldvalue.ExtractionVersion)
	b.Field(11).(*array.StringBuilder).Append(fieldvalue.NormalizationVersion)
	return sink.appended()
}

type fieldValueBulkRecord struct {
	ID       string
	Revision int64
	Deleted  bool
	Raw      []byte
	Proof    string
}

func streamFieldValueBulkRecords(ctx context.Context, path string, yield func(fieldValueBulkRecord) error) (resultErr error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	reader, err := file.NewParquetReader(f)
	if err != nil {
		_ = f.Close()
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, reader.Close()) }()
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: 4096}, memory.DefaultAllocator)
	if err != nil {
		return err
	}
	records, err := arrowReader.GetRecordReader(ctx, []int{2, 3, 5, 6, 7}, nil)
	if err != nil {
		return err
	}
	defer records.Release()
	for records.Next() {
		batch := records.RecordBatch()
		if batch.NumCols() != 5 {
			return errors.New("unexpected bulk field-value source column count")
		}
		ids, ok0 := batch.Column(0).(*array.String)
		revisions, ok1 := batch.Column(1).(*array.Int64)
		deleted, ok2 := batch.Column(2).(*array.Boolean)
		raw, ok3 := batch.Column(3).(*array.Binary)
		proofs, ok4 := batch.Column(4).(*array.String)
		if !ok0 || !ok1 || !ok2 || !ok3 || !ok4 || ids.NullN()+revisions.NullN()+deleted.NullN()+raw.NullN()+proofs.NullN() != 0 {
			return errors.New("unexpected bulk field-value source columns")
		}
		for i := 0; i < int(batch.NumRows()); i++ {
			if err := yield(fieldValueBulkRecord{ID: ids.Value(i), Revision: revisions.Value(i), Deleted: deleted.Value(i), Raw: raw.Value(i), Proof: proofs.Value(i)}); err != nil {
				return err
			}
		}
	}
	return records.Err()
}

// PrepareFieldValueBulkPlan converts a verified immutable record plan into
// selective occurrence/posting Parquet. Memory is bounded by one source Arrow
// page, one JSON record and two configured output batches; collection size only
// increases the number of immutable segment files and elapsed work.
func PrepareFieldValueBulkPlan(ctx context.Context, sourceDir, outputDir, namespace string, summary jsonprofile.Summary,
	signatures []jsonprofile.DiscoverySignature, source fieldvalue.SourceCut, extractor fieldvalue.Extractor,
	options FieldValueBulkOptions) (plan FieldValueBulkPlan, resultErr error) {
	if sourceDir == "" || outputDir == "" || !identifier.MatchString(namespace) || !source.Valid() || extractor.DigestKeyID == "" || len(extractor.DigestKey) < 32 {
		return plan, fieldvalue.ErrInvalid
	}
	options, err := normalizeFieldValueBulkOptions(options)
	if err != nil {
		return plan, err
	}
	sourcePlan, sourceDigest, _, err := LoadBulkPlan(ctx, sourceDir)
	if err != nil {
		return plan, err
	}
	if sourcePlan.Collection != summary.Source.Collection {
		return plan, errors.New("field-value source and schema collections differ")
	}
	catalog, err := fieldvalue.CatalogFromDiscovery(namespace, summary, signatures)
	if err != nil {
		return plan, err
	}
	if err = os.Mkdir(outputDir, 0o755); err != nil {
		return plan, fmt.Errorf("field-value bulk output directory must be new: %w", err)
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
	plan = FieldValueBulkPlan{Version: fieldValueBulkPlanVersion, Scope: catalog.Scope, Source: source,
		BuildKind:    fieldValueBulkCompletePopulation,
		SchemaSource: catalog.Source, SourceManifestDigest: sourceDigest, DigestKeyID: extractor.DigestKeyID,
		RetainValues: extractor.RetainValues, SelectedFieldIDs: selected, Segments: make([]FieldValueBulkSegment, 0, len(sourcePlan.Segments))}
	plan.Operation = fieldValueBulkOperation(sourceDigest, catalog, source, extractor.DigestKeyID, extractor.RetainValues)
	for _, sourceSegment := range sourcePlan.Segments {
		if err := ctx.Err(); err != nil {
			return plan, err
		}
		base := strings.TrimSuffix(sourceSegment.Path, filepath.Ext(sourceSegment.Path))
		occurrenceSink, err := newFieldValueOccurrenceSink(filepath.Join(outputDir, base+"-occurrences.parquet"), options.BatchRows)
		if err != nil {
			return plan, err
		}
		postingSink, err := newFieldValueParquetSink(filepath.Join(outputDir, base+"-postings.parquet"), fieldValuePostingArrowSchema(), options.BatchRows, options.BatchRows, compress.Codecs.Zstd, true, false)
		if err != nil {
			occurrenceSink.abort()
			return plan, err
		}
		segment := FieldValueBulkSegment{SourcePath: sourceSegment.Path, SourceSHA256: sourceSegment.SHA256, SourceRows: sourceSegment.Rows}
		streamErr := streamFieldValueBulkRecords(ctx, filepath.Join(sourceDir, sourceSegment.Path), func(raw fieldValueBulkRecord) error {
			plan.SourceRecords++
			if raw.Deleted {
				return nil
			}
			plan.IndexedRecords++
			segment.IndexedRecords++
			occurrences, extractErr := extractor.ExtractSelected(catalog, fieldvalue.Record{Scope: catalog.Scope, ID: raw.ID,
				Revision: raw.Revision, ContentProof: raw.Proof, Source: source, JSON: raw.Raw})
			if extractErr != nil {
				return extractErr
			}
			for _, occurrence := range occurrences {
				if err := appendFieldValueOccurrence(occurrenceSink, occurrence); err != nil {
					return err
				}
			}
			batch := fieldvalue.WriteBatch{Scope: catalog.Scope, Source: source, Records: []fieldvalue.RecordMutation{{
				RecordID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Occurrences: occurrences}}}
			for _, posting := range fieldValuePostingRows(batch) {
				if err := appendFieldValuePosting(postingSink, posting); err != nil {
					return err
				}
			}
			return nil
		})
		if streamErr != nil {
			occurrenceSink.abort()
			postingSink.abort()
			return plan, streamErr
		}
		segment.Occurrences, err = occurrenceSink.finish()
		if err != nil {
			postingSink.abort()
			return plan, err
		}
		segment.Postings, err = postingSink.finish()
		if err != nil {
			return plan, err
		}
		plan.OccurrenceRows += segment.Occurrences.Rows
		plan.PostingRows += segment.Postings.Rows
		plan.Segments = append(plan.Segments, segment)
	}
	if plan.SourceRecords != sourcePlan.LiveRows || plan.IndexedRecords != summary.RecordsSeen || plan.IndexedRecords != summary.RecordsProfiled {
		return plan, errors.New("field-value bulk source, schema and indexed populations differ")
	}
	wire, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return plan, err
	}
	wire = append(wire, '\n')
	if err = writeFieldValueBulkManifest(outputDir, wire); err != nil {
		return plan, err
	}
	complete = true
	return plan, nil
}

func writeFieldValueBulkManifest(outputDir string, wire []byte) error {
	tmp, err := os.CreateTemp(outputDir, ".manifest.json.partial-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(name)
		}
	}()
	if _, err = tmp.Write(wire); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, filepath.Join(outputDir, "manifest.json")); err != nil {
		return err
	}
	ok = true
	return nil
}

func fieldValueBulkFileEvidence(path string, expected *arrow.Schema) (int64, int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, "", err
	}
	h := sha256.New()
	bytes, err := io.Copy(h, f)
	if err != nil {
		f.Close()
		return 0, 0, "", err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		f.Close()
		return 0, 0, "", err
	}
	reader, err := file.NewParquetReader(f)
	if err != nil {
		f.Close()
		return 0, 0, "", err
	}
	rows := reader.NumRows()
	arrowReader, schemaErr := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if schemaErr == nil {
		var schema *arrow.Schema
		schema, schemaErr = arrowReader.Schema()
		if schemaErr == nil && !fieldValueSchemaShapeEqual(schema, expected) {
			schemaErr = fmt.Errorf("field-value Parquet schema differs: got %s want %s", schema, expected)
		}
	}
	err = errors.Join(schemaErr, reader.Close())
	return rows, bytes, hex.EncodeToString(h.Sum(nil)), err
}

func fieldValueSchemaShapeEqual(left, right *arrow.Schema) bool {
	if left.NumFields() != right.NumFields() {
		return false
	}
	for i := 0; i < left.NumFields(); i++ {
		a, b := left.Field(i), right.Field(i)
		if a.Name != b.Name || a.Nullable != b.Nullable || !arrow.TypeEqual(a.Type, b.Type) {
			return false
		}
	}
	return true
}

// LoadFieldValueBulkPlan validates the atomic handoff and every complete
// derived file before a publisher can mutate an Iceberg table. It returns a
// digest over the exact manifest bytes for durable checkpoint identity.
func LoadFieldValueBulkPlan(ctx context.Context, dir string) (FieldValueBulkPlan, string, error) {
	var plan FieldValueBulkPlan
	manifestPath := filepath.Join(dir, "manifest.json")
	info, err := os.Lstat(manifestPath)
	if err != nil || !info.Mode().IsRegular() {
		return plan, "", errors.New("field-value bulk manifest must be a regular file")
	}
	wire, err := os.ReadFile(manifestPath)
	if err != nil {
		return plan, "", err
	}
	if json.Unmarshal(wire, &plan) != nil || plan.Version != fieldValueBulkPlanVersion ||
		(plan.BuildKind != fieldValueBulkCompletePopulation && plan.BuildKind != fieldValueBulkSourceUnit && plan.BuildKind != fieldValueBulkSourceGroup) ||
		!strings.HasPrefix(plan.Operation, "field_values_") || len(plan.Operation) != len("field_values_")+64 ||
		!plan.Scope.Valid() || !plan.Source.Valid() || plan.SchemaSource.Collection.TenantID != plan.Scope.Tenant ||
		plan.SchemaSource.Collection.CollectionID != plan.Scope.Collection || plan.DigestKeyID == "" ||
		len(plan.SourceManifestDigest) != 64 || strings.Trim(plan.SourceManifestDigest, "0123456789abcdef") != "" ||
		plan.SourceRecords < 0 || plan.IndexedRecords < 0 || plan.IndexedRecords > plan.SourceRecords ||
		plan.OccurrenceRows < 0 || plan.PostingRows < 0 {
		return FieldValueBulkPlan{}, "", errors.New("invalid field-value bulk manifest")
	}
	for i, id := range plan.SelectedFieldIDs {
		if id == "" || i > 0 && plan.SelectedFieldIDs[i-1] >= id {
			return FieldValueBulkPlan{}, "", errors.New("invalid selected field identities")
		}
	}
	seenSource, seenDerived := map[string]bool{}, map[string]bool{}
	var sourceRows, indexedRecords, occurrenceRows, postingRows int64
	verify := func(staged FieldValueBulkFile, expected *arrow.Schema, requireBucket bool, bucketCount int) error {
		if !staged.present() {
			if staged.Rows != 0 || staged.FileBytes != 0 || staged.SHA256 != "" {
				return errors.New("partial empty field-value file identity")
			}
			return nil
		}
		if filepath.Base(staged.Path) != staged.Path || seenDerived[staged.Path] || staged.Rows < 1 || staged.FileBytes < 1 ||
			len(staged.SHA256) != 64 || strings.Trim(staged.SHA256, "0123456789abcdef") != "" {
			return errors.New("invalid field-value file identity")
		}
		if requireBucket && (staged.Bucket == nil || *staged.Bucket < 0 || int(*staged.Bucket) >= bucketCount) || !requireBucket && staged.Bucket != nil {
			return errors.New("invalid field-value file bucket")
		}
		seenDerived[staged.Path] = true
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, bytes, digest, err := fieldValueBulkFileEvidence(filepath.Join(dir, staged.Path), expected)
		if err != nil || rows != staged.Rows || bytes != staged.FileBytes || digest != staged.SHA256 {
			return errors.Join(errors.New("field-value file evidence differs"), err)
		}
		return nil
	}
	for _, segment := range plan.Segments {
		if filepath.Base(segment.SourcePath) != segment.SourcePath || seenSource[segment.SourcePath] ||
			segment.SourceRows < 1 || segment.IndexedRecords < 0 || segment.IndexedRecords > segment.SourceRows ||
			len(segment.SourceSHA256) != 64 || strings.Trim(segment.SourceSHA256, "0123456789abcdef") != "" {
			return FieldValueBulkPlan{}, "", errors.New("invalid field-value source segment identity")
		}
		seenSource[segment.SourcePath] = true
		if err := verify(segment.Occurrences, fieldValueOccurrenceArrowSchema(), false, 0); err != nil {
			return FieldValueBulkPlan{}, "", err
		}
		if err := verify(segment.Postings, fieldValuePostingArrowSchema(), false, 0); err != nil {
			return FieldValueBulkPlan{}, "", err
		}
		sourceRows += segment.SourceRows
		indexedRecords += segment.IndexedRecords
		occurrenceRows += segment.Occurrences.Rows
		postingRows += segment.Postings.Rows
	}
	if plan.BuildKind == fieldValueBulkSourceGroup {
		if len(plan.Segments) != 0 || len(plan.Units) == 0 || len(plan.Units) > 256 || plan.OccurrenceBuckets < 1 || plan.OccurrenceBuckets > 1024 ||
			plan.PostingBuckets < 1 || plan.PostingBuckets > 1024 || plan.PostingBuckets != min(plan.OccurrenceBuckets*2, 1024) {
			return FieldValueBulkPlan{}, "", errors.New("invalid field-value source group")
		}
		for i, unit := range plan.Units {
			if len(unit.ID) != 64 || strings.Trim(unit.ID, "0123456789abcdef") != "" || len(unit.Version) != 64 || strings.Trim(unit.Version, "0123456789abcdef") != "" ||
				unit.SourceRecords < 0 || unit.IndexedRecords < 0 || unit.IndexedRecords > unit.SourceRecords || i > 0 && plan.Units[i-1].ID >= unit.ID {
				return FieldValueBulkPlan{}, "", errors.New("invalid field-value source group unit")
			}
			sourceRows += unit.SourceRecords
			indexedRecords += unit.IndexedRecords
		}
		lastBucket := int32(-1)
		for _, file := range plan.OccurrenceFiles {
			if file.Bucket == nil || *file.Bucket <= lastBucket {
				return FieldValueBulkPlan{}, "", errors.New("unordered occurrence bucket files")
			}
			if err := verify(file, fieldValueOccurrenceArrowSchema(), true, plan.OccurrenceBuckets); err != nil {
				return FieldValueBulkPlan{}, "", err
			}
			lastBucket = *file.Bucket
			occurrenceRows += file.Rows
		}
		lastBucket = -1
		for _, file := range plan.PostingFiles {
			if file.Bucket == nil || *file.Bucket <= lastBucket {
				return FieldValueBulkPlan{}, "", errors.New("unordered posting bucket files")
			}
			if err := verify(file, fieldValuePostingArrowSchema(), true, plan.PostingBuckets); err != nil {
				return FieldValueBulkPlan{}, "", err
			}
			lastBucket = *file.Bucket
			postingRows += file.Rows
		}
	} else if len(plan.Units) != 0 || len(plan.OccurrenceFiles) != 0 || len(plan.PostingFiles) != 0 || plan.OccurrenceBuckets != 0 || plan.PostingBuckets != 0 {
		return FieldValueBulkPlan{}, "", errors.New("unexpected partitioned field-value files")
	}
	if sourceRows != plan.SourceRecords || indexedRecords != plan.IndexedRecords || occurrenceRows != plan.OccurrenceRows || postingRows != plan.PostingRows {
		return FieldValueBulkPlan{}, "", errors.New("field-value bulk manifest totals differ")
	}
	digest := sha256.Sum256(wire)
	return plan, hex.EncodeToString(digest[:]), nil
}
