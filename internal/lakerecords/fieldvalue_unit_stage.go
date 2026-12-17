package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/apache/arrow-go/v18/parquet/compress"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// fieldValueUnitStream supplies every live record in one immutable source unit.
// The caller owns snapshot/file enumeration; the staging contract owns selective
// extraction and immutable derived-file evidence.
type fieldValueUnitStream func(context.Context, func(fieldValueBulkRecord) error) error

// prepareFieldValueUnitPlan stages one authoritative Iceberg data-file unit. A
// unit is the durable restart boundary: failure before its derived commit simply
// rereads the immutable unit, while a successful commit is checkpointed by the
// field-value worker before it advances to the next unit.
func prepareFieldValueUnitPlan(ctx context.Context, outputDir, namespace string, summary jsonprofile.Summary,
	signatures []jsonprofile.DiscoverySignature, source fieldvalue.SourceCut, unit schemacatalog.SourceUnit,
	extractor fieldvalue.Extractor, options FieldValueBulkOptions, stream fieldValueUnitStream) (plan FieldValueBulkPlan, resultErr error) {
	if outputDir == "" || !identifier.MatchString(namespace) || !source.Valid() || unit.ID == "" || unit.Version == "" ||
		extractor.DigestKeyID == "" || len(extractor.DigestKey) < 32 || stream == nil {
		return plan, fieldvalue.ErrInvalid
	}
	options, err := normalizeFieldValueBulkOptions(options)
	if err != nil {
		return plan, err
	}
	catalog, err := fieldvalue.CatalogFromDiscovery(namespace, summary, signatures)
	if err != nil {
		return plan, err
	}
	if err = os.Mkdir(outputDir, 0o755); err != nil {
		return plan, fmt.Errorf("field-value unit output directory must be new: %w", err)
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
	unitWire, _ := json.Marshal([]string{"field-value-source-unit-v1", unit.ID, unit.Version})
	unitDigest := sha256.Sum256(unitWire)
	digest := hex.EncodeToString(unitDigest[:])
	plan = FieldValueBulkPlan{Version: fieldValueBulkPlanVersion, BuildKind: fieldValueBulkSourceUnit,
		Scope: catalog.Scope, Source: source, SchemaSource: catalog.Source, SourceManifestDigest: digest,
		DigestKeyID: extractor.DigestKeyID, RetainValues: extractor.RetainValues, SelectedFieldIDs: selected}
	plan.Operation = fieldValueBulkOperation(digest, catalog, source, extractor.DigestKeyID, extractor.RetainValues)

	occurrenceSink, err := newFieldValueOccurrenceSink(filepath.Join(outputDir, "occurrences.parquet"), options.BatchRows)
	if err != nil {
		return plan, err
	}
	postingSink, err := newFieldValueParquetSink(filepath.Join(outputDir, "postings.parquet"), fieldValuePostingArrowSchema(), options.BatchRows, options.BatchRows, compress.Codecs.Zstd, true, false)
	if err != nil {
		occurrenceSink.abort()
		return plan, err
	}
	segment := FieldValueBulkSegment{SourcePath: unit.ID + ".parquet", SourceSHA256: unit.Version}
	err = stream(ctx, func(raw fieldValueBulkRecord) error {
		plan.SourceRecords++
		segment.SourceRows++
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
			if appendErr := appendFieldValueOccurrence(occurrenceSink, occurrence); appendErr != nil {
				return appendErr
			}
		}
		batch := fieldvalue.WriteBatch{Scope: catalog.Scope, Source: source, Records: []fieldvalue.RecordMutation{{
			RecordID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Occurrences: occurrences}}}
		for _, posting := range fieldValuePostingRows(batch) {
			if appendErr := appendFieldValuePosting(postingSink, posting); appendErr != nil {
				return appendErr
			}
		}
		return nil
	})
	if err != nil {
		occurrenceSink.abort()
		postingSink.abort()
		return plan, err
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
	if segment.SourceRows > 0 {
		plan.Segments = []FieldValueBulkSegment{segment}
	}
	plan.OccurrenceRows = segment.Occurrences.Rows
	plan.PostingRows = segment.Postings.Rows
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
