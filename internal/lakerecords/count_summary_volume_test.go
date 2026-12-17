package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

const (
	countSummaryVolumeRightRecords     int64 = 2_232_500
	countSummaryVolumeRightOccurrences int64 = 120_584_573
	countSummaryVolumeLeftRecords      int64 = 23_500
	countSummaryVolumeLeftExtra        int64 = 1_000
	countSummaryVolumeBaseValues       int64 = 54
)

type countSummaryVolumeShapeResult struct {
	RightRecords       int64   `json:"right_records"`
	RightOccurrences   int64   `json:"right_occurrences"`
	LeftRecords        int64   `json:"left_records"`
	LeftOccurrences    int64   `json:"left_occurrences"`
	SourceBytes        int64   `json:"source_bytes"`
	SummaryBytes       int64   `json:"summary_bytes"`
	GenerateSeconds    float64 `json:"generate_seconds"`
	BuildSeconds       float64 `json:"build_seconds"`
	MeasureMillis      float64 `json:"measure_millis"`
	PeakSpillBytes     int64   `json:"peak_spill_bytes"`
	PeakWorkingBytes   int64   `json:"peak_working_bytes"`
	ProcessMaxRSSBytes int64   `json:"process_max_rss_bytes"`
	MatchedValues      int64   `json:"matched_values"`
	JoinPairs          string  `json:"join_pairs"`
	Exact              bool    `json:"exact"`
}

// TestCountSummaryVolumeShape is an explicit capacity preflight, not part of the
// ordinary unit suite. It reproduces the retained Intune repeated-array shape:
// 2,232,500 parent records with 54 or 55 sequence values and exactly 120,584,573
// occurrences. The source is generated directly as compatible occurrence
// Parquet so this gate measures the summary reduction rather than JSON rendering.
func TestCountSummaryVolumeShape(t *testing.T) {
	if os.Getenv("COUNT_SUMMARY_VOLUME_SHAPE") != "1" {
		t.Skip("set COUNT_SUMMARY_VOLUME_SHAPE=1 to run the 120,584,573-occurrence capacity preflight")
	}
	root := t.TempDir()
	requireCountSummaryVolumeDisk(t, root, 10<<30)
	input, spill := filepath.Join(root, "input"), filepath.Join(root, "spill")
	if err := os.MkdirAll(input, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(spill, 0o700); err != nil {
		t.Fatal(err)
	}

	rightExtra := countSummaryVolumeRightOccurrences - countSummaryVolumeRightRecords*countSummaryVolumeBaseValues
	if rightExtra <= 0 || rightExtra >= countSummaryVolumeRightRecords {
		t.Fatalf("invalid retained shape remainder %d", rightExtra)
	}
	leftOccurrences := countSummaryVolumeLeftRecords*countSummaryVolumeBaseValues + countSummaryVolumeLeftExtra
	generateStarted := time.Now()
	generateCountSummaryVolumeSource(t, filepath.Join(input, "left.parquet"), "intune_configuration_policies",
		countSummaryVolumeLeftRecords, countSummaryVolumeLeftExtra)
	generateCountSummaryVolumeSource(t, filepath.Join(input, "right.parquet"), "intune_devices",
		countSummaryVolumeRightRecords, rightExtra)
	generateElapsed := time.Since(generateStarted)
	sourceBytes := fileSize(t, filepath.Join(input, "left.parquet")) + fileSize(t, filepath.Join(input, "right.parquet"))

	left, right := countSummaryCoverage("intune_configuration_policies", countSummaryVolumeLeftRecords),
		countSummaryCoverage("intune_devices", countSummaryVolumeRightRecords)
	sources := []fieldvalue.CountSummarySource{
		{Coverage: left, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-left", Snapshot: "21"}},
		{Coverage: right, Occurrences: fieldvalue.SourceCut{TableUUID: "occ-right", Snapshot: "22"}},
	}
	stopMonitor := make(chan struct{})
	peakSpill := make(chan int64, 1)
	peakRoot := make(chan int64, 1)
	go monitorDirectoryBytes(spill, stopMonitor, peakSpill)
	go monitorDirectoryBytes(root, stopMonitor, peakRoot)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	buildStarted := time.Now()
	plan, err := BuildCountSummaryPlan(ctx, filepath.Join(input, "*.parquet"), filepath.Join(root, "summary"), sources,
		MembershipProjectionBuildOptions{MemoryMiB: 512, SpillMiB: 8192, Threads: 2,
			RowGroupRows: 65_536, TempDir: spill})
	buildElapsed := time.Since(buildStarted)
	close(stopMonitor)
	maxSpill := <-peakSpill
	maxWorking := <-peakRoot - sourceBytes
	if err != nil {
		t.Fatalf("120584573-occurrence count-summary build failed after %s (peak spill %d bytes, peak working %d bytes): %v",
			buildElapsed.Round(time.Millisecond), maxSpill, maxWorking, err)
	}

	loaded := loadGeneratedCountSummaries(t, plan, sources)
	leftSummary := loaded[countSummaryOracleKey(left.Collection, "sequence", fieldvalue.TypeInteger)]
	rightSummary := loaded[countSummaryOracleKey(right.Collection, "sequence", fieldvalue.TypeInteger)]
	assertCountSummaryVolumeShape(t, leftSummary, countSummaryVolumeLeftRecords, leftOccurrences, countSummaryVolumeLeftExtra)
	assertCountSummaryVolumeShape(t, rightSummary, countSummaryVolumeRightRecords,
		countSummaryVolumeRightOccurrences, rightExtra)
	measureStarted := time.Now()
	measurement, complete, err := fieldvalue.MeasureCountSummaries(leftSummary, rightSummary)
	measureElapsed := time.Since(measureStarted)
	expectedJoin := expectedVolumeJoinPairs(countSummaryVolumeLeftRecords, countSummaryVolumeLeftExtra,
		countSummaryVolumeRightRecords, rightExtra)
	if err != nil || !complete || measurement.MatchedDistinctValues != countSummaryVolumeBaseValues+1 ||
		measurement.Left.MatchedRecords != countSummaryVolumeLeftRecords ||
		measurement.Right.MatchedRecords != countSummaryVolumeRightRecords || measurement.JoinPairs != expectedJoin {
		t.Fatalf("inexact volume measurement complete=%t err=%v measurement=%+v expected_join=%s",
			complete, err, measurement, expectedJoin)
	}
	result := countSummaryVolumeShapeResult{
		RightRecords: countSummaryVolumeRightRecords, RightOccurrences: countSummaryVolumeRightOccurrences,
		LeftRecords: countSummaryVolumeLeftRecords, LeftOccurrences: leftOccurrences, SourceBytes: sourceBytes,
		SummaryBytes:    plan.Values.FileBytes + plan.Fields.FileBytes,
		GenerateSeconds: generateElapsed.Seconds(), BuildSeconds: buildElapsed.Seconds(),
		MeasureMillis: float64(measureElapsed.Microseconds()) / 1000, PeakSpillBytes: maxSpill,
		PeakWorkingBytes:   maxWorking,
		ProcessMaxRSSBytes: processMaxRSSBytes(), MatchedValues: measurement.MatchedDistinctValues,
		JoinPairs: measurement.JoinPairs, Exact: true,
	}
	wire, _ := json.Marshal(result)
	t.Logf("COUNT_SUMMARY_VOLUME_SHAPE_RESULT %s", wire)
}

func generateCountSummaryVolumeSource(t *testing.T, path, collection string, records, extra int64) {
	t.Helper()
	if records < 1 || extra < 0 || extra >= records {
		t.Fatalf("invalid generated source records=%d extra=%d", records, extra)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, setting := range []string{"SET threads=2", "SET memory_limit='512MiB'", "SET preserve_insertion_order=false"} {
		if _, err = db.Exec(setting); err != nil {
			t.Fatal(err)
		}
	}
	query := fmt.Sprintf(`COPY (
SELECT 'tenant-a' tenant,'default' namespace,'%s' collection,'sequence' field_id,
       printf('record-%%d',record_index) record_id,'raw-%s' table_uuid,'11' source_snapshot,
       'integer' value_type,sha256(CAST(event_index AS VARCHAR)) value_digest,'digest-key' digest_key_id,
       1::BIGINT occurrence_count,'%s' extraction_version,'%s' normalization_version,false known_noise
FROM range(%d) records(record_index)
CROSS JOIN LATERAL range(CASE WHEN record_index < %d THEN %d ELSE %d END) events(event_index)
) TO '%s' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 65536)`,
		membershipSQLString(collection), membershipSQLString(collection), fieldvalue.ExtractionVersion,
		fieldvalue.NormalizationVersion, records, extra, countSummaryVolumeBaseValues+1,
		countSummaryVolumeBaseValues, membershipSQLString(path))
	if _, err = db.Exec(query); err != nil {
		t.Fatal(err)
	}
}

func assertCountSummaryVolumeShape(t *testing.T, summary fieldvalue.CountSummary, records, occurrences, extra int64) {
	t.Helper()
	if !summary.Complete() || summary.KeyedRecords != records || summary.Occurrences != occurrences ||
		summary.Memberships != occurrences || summary.DistinctValues != countSummaryVolumeBaseValues+1 ||
		summary.DuplicateValues != countSummaryVolumeBaseValues+1 || summary.MaxMultiplicity != records ||
		summary.MaxValuesPerRecord != countSummaryVolumeBaseValues+1 || len(summary.Values) != int(countSummaryVolumeBaseValues+1) {
		t.Fatalf("unexpected volume summary: %+v", summary)
	}
	var foundExtra bool
	for _, value := range summary.Values {
		if value.Memberships == extra {
			foundExtra = true
		}
	}
	if !foundExtra {
		t.Fatalf("summary lacks the 55th-position population %d", extra)
	}
}

func expectedVolumeJoinPairs(leftRecords, leftExtra, rightRecords, rightExtra int64) string {
	base := new(big.Int).Mul(big.NewInt(leftRecords), big.NewInt(rightRecords))
	base.Mul(base, big.NewInt(countSummaryVolumeBaseValues))
	extra := new(big.Int).Mul(big.NewInt(leftExtra), big.NewInt(rightExtra))
	return base.Add(base, extra).String()
}

func monitorDirectoryBytes(path string, stop <-chan struct{}, result chan<- int64) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var peak int64
	for {
		if size := directoryBytes(path); size > peak {
			peak = size
		}
		select {
		case <-stop:
			if size := directoryBytes(path); size > peak {
				peak = size
			}
			result <- peak
			return
		case <-ticker.C:
		}
	}
}

func directoryBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			if info, infoErr := entry.Info(); infoErr == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func requireCountSummaryVolumeDisk(t *testing.T, path string, required uint64) {
	t.Helper()
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		t.Fatal(err)
	}
	available := uint64(stat.Bavail) * uint64(stat.Bsize)
	if available < required {
		t.Fatalf("volume preflight requires %d free bytes; only %d available", required, available)
	}
}

func processMaxRSSBytes() int64 {
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	rss := usage.Maxrss
	if runtime.GOOS != "darwin" {
		rss *= 1024
	}
	return rss
}
