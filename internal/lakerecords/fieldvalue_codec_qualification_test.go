package lakerecords

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/compress"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/volumeworld"
)

// TestFieldValueParquetCodecQualification is an explicit finite experiment, not
// part of ordinary go test. It reuses provider-shaped records from the retained
// volume world, extracts the same typed rows for every arm, and times only Arrow
// append/compression plus sink finalization. Alternative codecs never become a
// bulk plan and therefore cannot be published or acquire an operation identity.
func TestFieldValueParquetCodecQualification(t *testing.T) {
	dataset := os.Getenv("CONSTRUCTDB_CODEC_QUALIFY_DATASET")
	if dataset == "" {
		t.Skip("set CONSTRUCTDB_CODEC_QUALIFY_DATASET for the finite codec experiment")
	}
	sourceName := os.Getenv("CONSTRUCTDB_CODEC_QUALIFY_SOURCE")
	if sourceName == "" {
		sourceName = "armis_devices"
	}
	limit := 2000
	if raw := os.Getenv("CONSTRUCTDB_CODEC_QUALIFY_RECORDS"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 100 || parsed > 10000 {
			t.Fatalf("invalid CONSTRUCTDB_CODEC_QUALIFY_RECORDS=%q", raw)
		}
		limit = parsed
	}
	manifest, err := volumeworld.LoadManifest(dataset)
	if err != nil {
		t.Fatal(err)
	}
	var sourceFile volumeworld.FileEntry
	for _, candidate := range volumeworld.SourceFiles(manifest) {
		if candidate.Source == sourceName {
			sourceFile = candidate
			break
		}
	}
	if sourceFile.Path == "" {
		t.Fatalf("source %q is absent from the retained world", sourceName)
	}
	collection := jsonprofile.Collection{TenantID: "codec-qualification", CollectionID: sourceName}
	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: collection, Slice: "retained-prefix", Snapshot: sourceFile.SHA256}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	records := make([]fieldValueBulkRecord, 0, limit)
	err = volumeworld.ReadEnvelopes(context.Background(), dataset, sourceFile, func(envelope volumeworld.Envelope) error {
		if envelope.Op == "delete" {
			return nil
		}
		raw := append([]byte(nil), envelope.Raw...)
		if observeErr := profiler.Observe(raw); observeErr != nil {
			return observeErr
		}
		records = append(records, fieldValueBulkRecord{ID: envelope.ID, Revision: 1, Raw: raw, Proof: hashString(string(raw))})
		if len(records) == limit {
			return io.EOF
		}
		return nil
	})
	if err != nil || len(records) != limit {
		t.Fatalf("read retained records=%d: %v", len(records), err)
	}
	catalog, err := fieldvalue.CatalogFromDiscovery("codec_qualification", profiler.Summary(), profiler.DiscoverySignatures())
	if err != nil || len(catalog.Fields) == 0 {
		t.Fatalf("build retained catalog fields=%d: %v", len(catalog.Fields), err)
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "codec-qualification-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	source := fieldvalue.SourceCut{TableUUID: "codec-qualification-table", Snapshot: sourceFile.SHA256}
	type arm struct {
		name  string
		codec compress.Compression
	}
	arms := []arm{{"zstd", compress.Codecs.Zstd}, {"snappy", compress.Codecs.Snappy}, {"uncompressed", compress.Codecs.Uncompressed}}
	if os.Getenv("CONSTRUCTDB_CODEC_QUALIFY_REVERSE") == "1" {
		for left, right := 0, len(arms)-1; left < right; left, right = left+1, right-1 {
			arms[left], arms[right] = arms[right], arms[left]
		}
	}
	for _, candidate := range arms {
		dir := filepath.Join(t.TempDir(), candidate.name)
		if err = os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		occurrenceSink, sinkErr := newFieldValueParquetSink(filepath.Join(dir, "occurrences.parquet"), fieldValueOccurrenceArrowSchema(), 8192, 8192, candidate.codec, false, false)
		if sinkErr != nil {
			t.Fatal(sinkErr)
		}
		postingSink, sinkErr := newFieldValueParquetSink(filepath.Join(dir, "postings.parquet"), fieldValuePostingArrowSchema(), 8192, 8192, candidate.codec, true, false)
		if sinkErr != nil {
			occurrenceSink.abort()
			t.Fatal(sinkErr)
		}
		var occurrenceElapsed, postingElapsed time.Duration
		var emptyLineageRows int64
		for _, raw := range records {
			occurrences, extractErr := extractor.ExtractSelected(catalog, fieldvalue.Record{Scope: catalog.Scope,
				ID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Source: source, JSON: raw.Raw})
			if extractErr != nil {
				occurrenceSink.abort()
				postingSink.abort()
				t.Fatal(extractErr)
			}
			started := time.Now()
			for _, occurrence := range occurrences {
				if len(occurrence.MemberLineage) == 0 {
					emptyLineageRows++
				}
				if appendErr := appendFieldValueOccurrence(occurrenceSink, occurrence); appendErr != nil {
					occurrenceSink.abort()
					postingSink.abort()
					t.Fatal(appendErr)
				}
			}
			occurrenceElapsed += time.Since(started)
			batch := fieldvalue.WriteBatch{Scope: catalog.Scope, Source: source, Records: []fieldvalue.RecordMutation{{
				RecordID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Occurrences: occurrences}}}
			postings := fieldValuePostingRows(batch)
			started = time.Now()
			for _, posting := range postings {
				if appendErr := appendFieldValuePosting(postingSink, posting); appendErr != nil {
					occurrenceSink.abort()
					postingSink.abort()
					t.Fatal(appendErr)
				}
			}
			postingElapsed += time.Since(started)
		}
		finishStarted := time.Now()
		occurrenceFile, finishErr := occurrenceSink.finish()
		if finishErr != nil {
			postingSink.abort()
			t.Fatal(finishErr)
		}
		postingFile, finishErr := postingSink.finish()
		finishElapsed := time.Since(finishStarted)
		if finishErr != nil {
			t.Fatal(finishErr)
		}
		if occurrenceFile.Rows < 1 || postingFile.Rows < 1 {
			t.Fatalf("codec %s emitted empty files", candidate.name)
		}
		if rows, bytes, digest, verifyErr := fieldValueBulkFileEvidence(filepath.Join(dir, occurrenceFile.Path), fieldValueOccurrenceArrowSchema()); verifyErr != nil || rows != occurrenceFile.Rows || bytes != occurrenceFile.FileBytes || digest != occurrenceFile.SHA256 {
			t.Fatalf("codec %s occurrence evidence differs rows=%d bytes=%d digest=%s err=%v", candidate.name, rows, bytes, digest, verifyErr)
		}
		if rows, bytes, digest, verifyErr := fieldValueBulkFileEvidence(filepath.Join(dir, postingFile.Path), fieldValuePostingArrowSchema()); verifyErr != nil || rows != postingFile.Rows || bytes != postingFile.FileBytes || digest != postingFile.SHA256 {
			t.Fatalf("codec %s posting evidence differs rows=%d bytes=%d digest=%s err=%v", candidate.name, rows, bytes, digest, verifyErr)
		}
		t.Logf("codec=%s records=%d fields=%d occurrence_rows=%d empty_lineage_rows=%d posting_rows=%d occurrence_append_ms=%d posting_append_ms=%d finish_ms=%d output_bytes=%d",
			candidate.name, len(records), len(catalog.Fields), occurrenceFile.Rows, emptyLineageRows, postingFile.Rows,
			occurrenceElapsed.Milliseconds(), postingElapsed.Milliseconds(), finishElapsed.Milliseconds(), occurrenceFile.FileBytes+postingFile.FileBytes)
	}
}
