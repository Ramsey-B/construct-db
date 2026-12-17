package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

type memoryCountCheckpoint struct {
	objects map[string]map[string][]byte
	saveErr error
}

func (s *memoryCountCheckpoint) Save(_ context.Context, key, dir string) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	files := map[string][]byte{}
	for _, name := range []string{"manifest.json", "values.parquet", "fields.parquet"} {
		wire, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		files[name] = wire
	}
	s.objects[key] = files
	return nil
}

func (s *memoryCountCheckpoint) Restore(_ context.Context, key, dir string) (bool, error) {
	files, ok := s.objects[key]
	if !ok {
		return false, nil
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return false, err
	}
	for name, wire := range files {
		if err := os.WriteFile(filepath.Join(dir, name), wire, 0o600); err != nil {
			return false, err
		}
	}
	return true, nil
}

func TestCountSummaryCheckpointRecoversWithoutSourceRead(t *testing.T) {
	root, _, plan := partitionedSummaryFixture(t)
	ctx := context.Background()
	store := &memoryCountCheckpoint{objects: map[string]map[string][]byte{}}
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, TempDir: t.TempDir(), CountSummaryCheckpoints: store}
	unit := countSummaryBuildUnit{Collection: plan.Sources[0].Coverage.Collection, Source: plan.Sources[0],
		InputProof: strings.Repeat("a", 64), SourceSQL: `SELECT nonexistent_source`}
	// Promote an existing verified local checkpoint. The deliberately invalid
	// source query must never run on either the local or bucket-recovery path.
	before, err := loadOrBuildCountSummaryUnit(ctx, openCountCheckpointTest, filepath.Join(root, "checkpoints"), unit, options)
	if err != nil || len(store.objects) != 1 {
		t.Fatal("checkpoint promotion", err)
	}
	freshHost := t.TempDir()
	after, err := loadOrBuildCountSummaryUnit(ctx, openCountCheckpointTest, freshHost, unit, options)
	if err != nil || !sameCountSummaryArtifact(before.Values, after.Values) || !sameCountSummaryArtifact(before.Fields, after.Fields) {
		t.Fatal("host loss recovery", err)
	}
	// A different source/input identity must not reuse this object.
	changed := unit
	changed.InputProof = strings.Repeat("b", 64)
	if _, err = loadOrBuildCountSummaryUnit(ctx, openCountCheckpointTest, t.TempDir(), changed, options); err == nil {
		t.Fatal("changed source reused the completed unit")
	}
	for _, files := range store.objects {
		files["values.parquet"] = append(files["values.parquet"], 'x')
	}
	if _, err = loadOrBuildCountSummaryUnit(ctx, openCountCheckpointTest, t.TempDir(), unit, options); err == nil {
		t.Fatal("corrupt bucket checkpoint accepted")
	}
}

func TestCountSummaryCheckpointSaveFailureRetainsLocalProgress(t *testing.T) {
	root, _, plan := partitionedSummaryFixture(t)
	failure := errors.New("unavailable checkpoint store")
	store := &memoryCountCheckpoint{objects: map[string]map[string][]byte{}, saveErr: failure}
	unit := countSummaryBuildUnit{Collection: plan.Sources[0].Coverage.Collection, Source: plan.Sources[0],
		InputProof: strings.Repeat("a", 64), SourceSQL: `SELECT nonexistent_source`}
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, TempDir: t.TempDir(), CountSummaryCheckpoints: store}
	checkpoints := filepath.Join(root, "checkpoints")
	if _, err := loadOrBuildCountSummaryUnit(context.Background(), openCountCheckpointTest, checkpoints, unit, options); !errors.Is(err, failure) {
		t.Fatal("failed upload reported as durable success", err)
	}
	store.saveErr = nil
	if _, err := loadOrBuildCountSummaryUnit(context.Background(), openCountCheckpointTest, checkpoints, unit, options); err != nil {
		t.Fatal("retry recomputed/discarded local checkpoint", err)
	}
}

func openCountCheckpointTest(context.Context) (*sql.DB, error) {
	return sql.Open("duckdb", "")
}

func TestCountSummaryRecordCheckpointResumesWithoutBucketScan(t *testing.T) {
	root := t.TempDir()
	coverage := countSummaryCoverage("assets", 2)
	input := filepath.Join(root, "input.parquet")
	writeCountSummaryOccurrences(t, input, []fieldvalue.Occurrence{
		countSummaryOccurrence(coverage, "owner", "one", 7, false),
		countSummaryOccurrence(coverage, "owner", "two", 7, false),
		countSummaryOccurrence(coverage, "owner", "one", 8, false),
	})
	unit := countSummaryBuildUnit{Collection: coverage.Collection, InputProof: strings.Repeat("c", 64),
		Source:    fieldvalue.CountSummarySource{Coverage: coverage, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-source", Snapshot: "21"}},
		SourceSQL: "SELECT * FROM read_parquet(?)", SourceArgs: []any{input}}
	options := MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 1, RowGroupRows: 2048, TempDir: t.TempDir()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = WithFieldValuePhaseObserver(ctx, func(event FieldValuePhaseEvent) {
		if event.Phase == "count_summary_finish_start" {
			cancel()
		}
	})
	if _, err := loadOrBuildCountSummaryUnit(ctx, openCountCheckpointTest, root, unit, options); !errors.Is(err, context.Canceled) {
		t.Fatalf("merge should have stopped after checkpoint: %v", err)
	}
	checkpoints, err := filepath.Glob(filepath.Join(root, "records-*"))
	if err != nil || len(checkpoints) != 1 {
		t.Fatalf("expected one durable record checkpoint, found %v: %v", checkpoints, err)
	}
	if err = os.Remove(input); err != nil {
		t.Fatal(err)
	}
	noSource := func(context.Context) (*sql.DB, error) {
		t.Error("the occurrence cut was opened while resuming a sealed record checkpoint")
		return nil, ErrEvidence
	}
	part := filepath.Join(checkpoints[0], "value-parts", "part-0000.parquet")
	wire, err := os.ReadFile(part)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(part, append(append([]byte(nil), wire...), 'x'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = loadOrBuildCountSummaryUnit(context.Background(), noSource, root, unit, options); !errors.Is(err, ErrEvidence) {
		t.Fatalf("corrupt partial file accepted: %v", err)
	}
	if err = os.WriteFile(part, wire, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := loadOrBuildCountSummaryUnit(context.Background(), noSource, root, unit, options)
	if err != nil || out.Values.Rows != 2 || out.Fields.Rows != 1 {
		t.Fatalf("resumed projection: %+v, %v", out, err)
	}
}
