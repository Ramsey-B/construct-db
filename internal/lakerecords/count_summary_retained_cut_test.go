package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// Compare the bounded DuckDB reduction on the very same protected
// source. The resulting artifacts stay private to this measurement.
func TestRetainedCountSummaryBoundedReduction(t *testing.T) {
	entry, snapshotID, root := retainedCountSummaryInput(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s := entry.Source
	inputs := []CountSummaryInputCut{{
		Snapshot:    TableSnapshot{TableUUID: s.Occurrences.TableUUID, SnapshotID: snapshotID, MetadataLocation: entry.MetadataLocation},
		Collections: []string{s.Coverage.Collection},
	}}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx = WithFieldValuePhaseObserver(ctx, func(event FieldValuePhaseEvent) {
		if event.Elapsed > 0 {
			t.Logf("count phase=%s seconds=%.3f success=%t", event.Phase, event.Elapsed.Seconds(), event.Success)
		}
	})
	start := time.Now()
	plan, err := BuildCountSummaryPlanFromSnapshots(ctx, completeQueryReaderOpen, inputs, filepath.Join(root, "plan"), []fieldvalue.CountSummarySource{s},
		MembershipProjectionBuildOptions{MemoryMiB: 512, SpillMiB: 2048, Threads: 1, RowGroupRows: 65536, TempDir: filepath.Join(root, "spill")})
	if err != nil {
		t.Fatal("bounded reduction", time.Since(start), preparedDecisionError(err))
	}
	values, fields := plan.Artifacts()
	if len(values) != 1 || len(fields) != 1 {
		t.Fatal("unexpected artifact ownership", len(values), len(fields))
	}
	peak, peakErr := externalMemoryCgroup("memory.peak")
	t.Logf("retained_bounded_reduction seconds=%.3f peak_bytes=%d value_rows=%d value_bytes=%d source_proof=%s",
		time.Since(start).Seconds(), peak, values[0].Rows, values[0].FileBytes, plan.SourceProof)
	if peakErr != nil || peak > 2<<30 {
		t.Fatal("process envelope mismatch", peakErr)
	}
}

func retainedCountSummaryInput(t *testing.T) (TrinoSummaryAdmissionEntry, int64, string) {
	t.Helper()
	path := os.Getenv("COUNT_SUMMARY_RETAINED_ENTRY")
	if path == "" {
		t.Skip("explicit retained count admission entry required")
	}
	root := os.Getenv("COUNT_SUMMARY_RETAINED_OUTPUT")
	if !filepath.IsAbs(root) {
		t.Fatal("explicit private absolute output directory required")
	}
	wire, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var entry TrinoSummaryAdmissionEntry
	if err := json.Unmarshal(wire, &entry); err != nil {
		t.Fatal(err)
	}
	s := entry.Source
	if !s.Valid() || s.Occurrences.Snapshot != "3282839878873216029" || s.Coverage.ExpectedRecords != 3145728 {
		t.Fatal("expected the retained failure cut")
	}
	snapshotID, err := strconv.ParseInt(s.Occurrences.Snapshot, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return entry, snapshotID, root
}

// Run in a separate process so the test oracle does not share native
// allocators, work buffers or memory accounting with the reducer it checks.
func TestRetainedCountSummaryOrderedOracle(t *testing.T) {
	entry, snapshotID, root := retainedCountSummaryInput(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	plan, _, err := LoadCountSummaryPlan(ctx, filepath.Join(root, "plan"))
	if err != nil {
		t.Fatal(err)
	}
	wantProof, err := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{entry.Source})
	if err != nil || plan.SourceProof != wantProof {
		t.Fatal("plan source proof mismatch", err)
	}
	values, fields := plan.Artifacts()
	if len(values) != 1 || len(fields) != 1 {
		t.Fatal("unexpected artifact ownership", len(values), len(fields))
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "SET threads=1"); err != nil {
		t.Fatal(err)
	}
	var memberships, occurrences, distinct int64
	err = db.QueryRowContext(ctx, "SELECT sum(memberships),sum(occurrences),sum(distinct_values) FROM read_parquet(?)", fields[0].Path).Scan(&memberships, &occurrences, &distinct)
	if err != nil || occurrences != 16777216 || distinct <= 0 || values[0].Rows != distinct {
		t.Fatal("artifact count totals mismatch", err)
	}
	oracleStart := time.Now()
	oracleMemberships, oracleOccurrences, oracleDistinct, err := verifyRetainedCountValues(ctx, entry, snapshotID, t.TempDir(), db, values[0].Path)
	if err != nil {
		t.Fatal("independent ordered occurrence oracle", preparedDecisionError(err))
	}
	t.Logf("ordered_occurrence_oracle seconds=%.3f memberships=%d occurrences=%d distinct_values=%d", time.Since(oracleStart).Seconds(), oracleMemberships, oracleOccurrences, oracleDistinct)
	if memberships != oracleMemberships || occurrences != oracleOccurrences || distinct != oracleDistinct {
		t.Fatal("field totals disagree with the ordered occurrence oracle")
	}
}

// Stream the pinned occurrence cut in value/parent order and compare every
// value to the materialized artifact. This independently counts adjacent
// parents with the same value without sharing the production hash reductions
// or assuming that the separate posting projection indexes the same population.
func verifyRetainedCountValues(ctx context.Context, entry TrinoSummaryAdmissionEntry, snapshotID int64, root string, output *sql.DB, path string) (memberships, occurrences, distinct int64, err error) {
	source, err := completeQueryReaderOpen(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	defer source.Close()
	options := MembershipProjectionBuildOptions{MemoryMiB: 512, SpillMiB: 2048, Threads: 1, TempDir: filepath.Join(root, "oracle-spill")}
	if err := configureMembershipProjectionDB(ctx, source, options); err != nil {
		return 0, 0, 0, err
	}
	coverage := entry.Source.Coverage
	// Stage one local file, then sort each disjoint digest prefix independently.
	// This caps the oracle's sort state and avoids rereading the bucket per prefix.
	input := filepath.Join(root, "occurrences.parquet")
	_, err = source.ExecContext(ctx, `COPY (SELECT field_id,value_type,value_digest,record_id,occurrence_count,known_noise
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND digest_key_id=?)
TO '`+membershipSQLString(input)+`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 32768)`,
		entry.MetadataLocation, snapshotID, coverage.Tenant, coverage.Namespace, coverage.Collection, coverage.DigestKeyID)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("staging ordered source input: %w", err)
	}
	for _, prefix := range "0123456789abcdef" {
		m, o, d, compareErr := compareRetainedCountRange(ctx, source, output, input, path, string(prefix))
		if compareErr != nil {
			return 0, 0, 0, fmt.Errorf("digest prefix %c: %w", prefix, compareErr)
		}
		memberships, occurrences, distinct = memberships+m, occurrences+o, distinct+d
	}
	return memberships, occurrences, distinct, nil
}

func compareRetainedCountRange(ctx context.Context, source, output *sql.DB, input, path, prefix string) (memberships, occurrences, distinct int64, err error) {
	occ, err := source.QueryContext(ctx, `SELECT field_id,value_type,value_digest,record_id,occurrence_count,known_noise
FROM read_parquet(?) WHERE starts_with(value_digest,?) ORDER BY field_id,value_type,value_digest,record_id`, input, prefix)
	if err != nil {
		return 0, 0, 0, err
	}
	defer occ.Close()
	vals, err := output.QueryContext(ctx, `SELECT field_id,value_type,value_digest,memberships,occurrences,known_noise
FROM read_parquet(?) WHERE starts_with(value_digest,?)`, path, prefix)
	if err != nil {
		return 0, 0, 0, err
	}
	defer vals.Close()

	type valueKey struct{ field, kind, digest string }
	var previous valueKey
	var previousParent string
	var valueMemberships, valueOccurrences int64
	var previousNoise bool
	compareValue := func() error {
		if !vals.Next() {
			return fmt.Errorf("missing value after %d value groups: %v", distinct, vals.Err())
		}
		var key valueKey
		var memberCount, occurrenceCount int64
		var noise bool
		if err := vals.Scan(&key.field, &key.kind, &key.digest, &memberCount, &occurrenceCount, &noise); err != nil {
			return err
		}
		if key != previous || memberCount != valueMemberships || occurrenceCount != valueOccurrences || noise != previousNoise {
			return fmt.Errorf("value group %d mismatch: artifact memberships=%d occurrences=%d, source memberships=%d occurrences=%d", distinct, memberCount, occurrenceCount, valueMemberships, valueOccurrences)
		}
		memberships += valueMemberships
		occurrences += valueOccurrences
		distinct++
		return nil
	}
	for occ.Next() {
		var key valueKey
		var parent string
		var count int64
		var noise bool
		if err := occ.Scan(&key.field, &key.kind, &key.digest, &parent, &count, &noise); err != nil {
			return 0, 0, 0, err
		}
		if valueMemberships == 0 || key != previous {
			if valueMemberships != 0 {
				if err := compareValue(); err != nil {
					return 0, 0, 0, err
				}
			}
			previous, previousParent, previousNoise = key, parent, noise
			valueMemberships, valueOccurrences = 1, 0
		} else if parent != previousParent {
			valueMemberships++
			previousParent = parent
		}
		if noise != previousNoise {
			return 0, 0, 0, fmt.Errorf("inconsistent noise in source value group %d", distinct)
		}
		valueOccurrences += count
	}
	if err := occ.Err(); err != nil {
		return 0, 0, 0, err
	}
	if valueMemberships != 0 {
		if err := compareValue(); err != nil {
			return 0, 0, 0, err
		}
	}
	if vals.Next() {
		return 0, 0, 0, fmt.Errorf("extra artifact values after %d source value groups", distinct)
	}
	return memberships, occurrences, distinct, vals.Err()
}
