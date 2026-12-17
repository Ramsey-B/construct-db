package lakerecords

import (
	"context"
	"database/sql"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/volumeworld"
)

// TestPostingRowGroupRetainedQualification is an explicit production-shaped
// stage-only experiment. It reads one immutable retained source shard twice:
// once to infer the complete shard schema and once through the same grouped
// writer used by the worker. It creates no catalog, control-plane or coverage
// state and cannot publish its temporary plan.
func TestPostingRowGroupRetainedQualification(t *testing.T) {
	dataset := os.Getenv("CONSTRUCTDB_POSTING_GROUP_QUALIFY_DATASET")
	if dataset == "" {
		t.Skip("set CONSTRUCTDB_POSTING_GROUP_QUALIFY_DATASET for the retained row-group experiment")
	}
	sourceName := os.Getenv("CONSTRUCTDB_POSTING_GROUP_QUALIFY_SOURCE")
	if sourceName == "" {
		sourceName = "armis_devices"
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
	if sourceFile.Path == "" || sourceFile.Records < 1 || sourceFile.Records > fieldValueGroupMaxRecords || sourceFile.FileBytes < 1 || sourceFile.FileBytes > fieldValueGroupMaxBytes {
		t.Fatalf("source %q has no bounded retained shard", sourceName)
	}
	collection := jsonprofile.Collection{TenantID: "rowgroup-qualification", CollectionID: sourceName}
	profileSource := jsonprofile.Source{Collection: collection, Slice: "retained-shard", Snapshot: sourceFile.SHA256}
	profiler, err := jsonprofile.New(profileSource, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	var profiled int64
	err = volumeworld.ReadEnvelopes(context.Background(), dataset, sourceFile, func(envelope volumeworld.Envelope) error {
		if envelope.Op == "delete" {
			return nil
		}
		profiled++
		return profiler.Observe(envelope.Raw)
	})
	if err != nil || profiled != sourceFile.Records {
		t.Fatalf("profile retained shard records=%d declared=%d: %v", profiled, sourceFile.Records, err)
	}
	extractor := fieldvalue.Extractor{DigestKeyID: "rowgroup-qualification-key-v1", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	cut := fieldvalue.SourceCut{TableUUID: "rowgroup-qualification-table", Snapshot: sourceFile.SHA256}
	unit := schemacatalog.SourceUnit{ID: sourceFile.SHA256, Version: sourceFile.SHA256, MaxRecords: sourceFile.Records, MaxBytes: sourceFile.FileBytes}
	var phase FieldValuePhaseEvent
	ctx := WithFieldValuePhaseObserver(context.Background(), func(event FieldValuePhaseEvent) { phase = event })
	var peak atomic.Uint64
	stopMemory := make(chan struct{})
	doneMemory := make(chan struct{})
	go func() {
		defer close(doneMemory)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			for current := peak.Load(); stats.Alloc > current && !peak.CompareAndSwap(current, stats.Alloc); current = peak.Load() {
			}
			select {
			case <-stopMemory:
				return
			case <-ticker.C:
			}
		}
	}()
	started := time.Now()
	planDir := t.TempDir() + "/plan"
	plan, err := prepareFieldValueGroupPlan(ctx, planDir, "rowgroup_qualification", profiler.Summary(), profiler.DiscoverySignatures(), cut,
		[]schemacatalog.SourceUnit{unit}, extractor, 16, FieldValueBulkOptions{}, func(streamCtx context.Context, selected schemacatalog.SourceUnit, yield func(fieldValueBulkRecord) error) error {
			if selected != unit {
				return fieldvalue.ErrInvalid
			}
			return volumeworld.ReadEnvelopes(streamCtx, dataset, sourceFile, func(envelope volumeworld.Envelope) error {
				if envelope.Op == "delete" {
					return nil
				}
				return yield(fieldValueBulkRecord{ID: envelope.ID, Revision: 1, Raw: envelope.Raw, Proof: hashString(string(envelope.Raw))})
			})
		})
	close(stopMemory)
	<-doneMemory
	if err != nil {
		t.Fatal(err)
	}
	loaded, _, err := LoadFieldValueBulkPlan(context.Background(), planDir)
	if err != nil || loaded.PostingRows != plan.PostingRows || loaded.OccurrenceRows != plan.OccurrenceRows {
		t.Fatalf("deep verification failed: %v", err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var groups, expectedGroups, bloomGroups int64
	for _, file := range plan.PostingFiles {
		var fileGroups, fileBlooms int64
		err = db.QueryRow(`SELECT count(*),count(*) FILTER(WHERE bloom_filter_offset IS NOT NULL AND bloom_filter_length>0)
FROM parquet_metadata(?) WHERE path_in_schema='value_digest'`, planDir+"/"+file.Path).Scan(&fileGroups, &fileBlooms)
		if err != nil {
			t.Fatal(err)
		}
		groups += fileGroups
		bloomGroups += fileBlooms
		expectedGroups += (file.Rows + fieldValuePostingRowGroupRows - 1) / fieldValuePostingRowGroupRows
	}
	if groups != expectedGroups || bloomGroups != groups || !phase.Success || phase.PostingRows != plan.PostingRows {
		t.Fatalf("unexpected retained row groups groups=%d expected=%d blooms=%d phase=%+v", groups, expectedGroups, bloomGroups, phase)
	}
	t.Logf("POSTING_ROWGROUP_RETAINED_RESULT source=%s records=%d fields=%d occurrence_rows=%d posting_rows=%d posting_files=%d posting_row_groups=%d peak_go_alloc_bytes=%d output_bytes=%d elapsed_ms=%d exact=true",
		sourceName, plan.SourceRecords, len(plan.SelectedFieldIDs), plan.OccurrenceRows, plan.PostingRows, len(plan.PostingFiles), groups,
		peak.Load(), phase.OutputBytes, time.Since(started).Milliseconds())
}
