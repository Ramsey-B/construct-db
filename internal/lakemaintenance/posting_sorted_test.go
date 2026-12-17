package lakemaintenance

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func sortedPostingFixtureTask(t *testing.T, index int, lower, upper byte) table.FileScanTask {
	t.Helper()
	builder, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData,
		fmt.Sprintf("s3://fixture/data/postings-sorted-v1/%d.parquet", index), iceberg.ParquetFile,
		nil, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	return table.FileScanTask{File: builder.
		LowerBoundValues(map[int][]byte{8: bytes.Repeat([]byte{lower}, 64)}).
		UpperBoundValues(map[int][]byte{8: bytes.Repeat([]byte{upper}, 64)}).
		Build()}
}

func TestSortedPostingRangesRequireGlobalNonOverlap(t *testing.T) {
	nonoverlapping := []table.FileScanTask{
		sortedPostingFixtureTask(t, 1, '0', '3'),
		sortedPostingFixtureTask(t, 2, '4', '9'),
		sortedPostingFixtureTask(t, 3, 'a', 'f'),
	}
	overlaps, err := sortedPostingRangesOverlap(nonoverlapping, 8)
	if err != nil || overlaps {
		t.Fatalf("disjoint sorted ranges rejected: overlap=%t err=%v", overlaps, err)
	}
	overlapping := append([]table.FileScanTask(nil), nonoverlapping...)
	overlapping[1] = sortedPostingFixtureTask(t, 4, '2', '9')
	overlaps, err = sortedPostingRangesOverlap(overlapping, 8)
	if err != nil || !overlaps {
		t.Fatalf("overlapping sorted ranges admitted: overlap=%t err=%v", overlaps, err)
	}
	equalBoundary := []table.FileScanTask{
		sortedPostingFixtureTask(t, 5, '0', '5'),
		sortedPostingFixtureTask(t, 6, '5', 'f'),
	}
	overlaps, err = sortedPostingRangesOverlap(equalBoundary, 8)
	if err != nil || !overlaps {
		t.Fatalf("equal digest boundary must consolidate: overlap=%t err=%v", overlaps, err)
	}
}

func TestDeduplicateSortedPostingTasksUsesImmutablePathIdentity(t *testing.T) {
	first := sortedPostingFixtureTask(t, 1, '0', 'f')
	second := sortedPostingFixtureTask(t, 2, '0', 'f')
	got, err := deduplicateSortedPostingTasks([]table.FileScanTask{first, second, first})
	if err != nil || len(got) != 2 || got[0].File.FilePath() != first.File.FilePath() || got[1].File.FilePath() != second.File.FilePath() {
		t.Fatalf("unexpected canonical tasks: paths=%v err=%v", got, err)
	}
	conflictingBuilder, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData,
		first.File.FilePath(), iceberg.ParquetFile, nil, nil, nil, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = deduplicateSortedPostingTasks([]table.FileScanTask{first, {File: conflictingBuilder.Build()}}); err == nil {
		t.Fatal("conflicting metadata for one immutable path was admitted")
	}
}

func TestDeduplicateSortedPostingTasksPreservesDeletes(t *testing.T) {
	first := sortedPostingFixtureTask(t, 1, '0', 'f')
	deleted := func(path string, count int64) iceberg.DataFile {
		t.Helper()
		b, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, count, 100)
		if err != nil {
			t.Fatal(err)
		}
		return b.Build()
	}
	one, two := deleted("s3://fixture/d1.parquet", 1), deleted("s3://fixture/d2.parquet", 2)
	first.DeleteFiles = []iceberg.DataFile{one}
	duplicate := first
	duplicate.DeleteFiles = []iceberg.DataFile{one, two}
	got, err := deduplicateSortedPostingTasks([]table.FileScanTask{first, duplicate})
	if err != nil || len(got) != 1 || len(got[0].DeleteFiles) != 2 {
		t.Fatal(got, err)
	}
	duplicate.DeleteFiles = []iceberg.DataFile{deleted(one.FilePath(), 3)}
	if _, err = deduplicateSortedPostingTasks([]table.FileScanTask{first, duplicate}); err == nil {
		t.Fatal("conflicting delete metadata accepted")
	}
}

func TestRetrySortedPostingWithOneThread(t *testing.T) {
	if sortedPostingInitialSpillGiB != 8 || sortedPostingRetrySpillGiB != 8 {
		t.Fatal("sorted posting spill envelopes changed")
	}
	for _, test := range []struct {
		message string
		want    bool
	}{
		{"Out of Memory Error: could not allocate block of size 256.0 KiB", true},
		{"IO Error: max_temp_directory_size limit reached", true},
		{"HTTP Error: source object unavailable", false},
		{"catalog conflict", false},
	} {
		if got := retrySortedPostingWithOneThread(errors.New(test.message)); got != test.want {
			t.Fatalf("retry classification for %q: got %t want %t", test.message, got, test.want)
		}
	}
	if retrySortedPostingWithOneThread(nil) {
		t.Fatal("nil error requested retry")
	}
}

func TestSortPostingParquetPreservesRowsAndBuildsMonotonicRanges(t *testing.T) {
	temporary := t.TempDir()
	database, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	inputs := []string{filepath.Join(temporary, "even.parquet"), filepath.Join(temporary, "odd.parquet")}
	for index, output := range inputs {
		statement := `COPY (
			SELECT lpad(CAST((i * 7919) % 131072 AS VARCHAR), 6, '0') value_digest,
				'string' value_type, 'devices' collection, 'owner' field_id,
				CAST(i AS VARCHAR) record_id, i record_revision
			FROM range(?, 131072, 2) rows(i)
		) TO ` + sqlLiteral(output) + ` (FORMAT PARQUET, ROW_GROUP_SIZE 32768)`
		if _, err = database.Exec(statement, index); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = inspectSortedPosting(inputs[0]); err == nil {
		t.Fatal("shuffled input unexpectedly satisfied the sorted range invariant")
	}
	output := filepath.Join(temporary, "sorted.parquet")
	if err = sortPostingParquet(context.Background(), temporary, inputs, output, sortedPostingRowGroupV1); err != nil {
		t.Fatal(err)
	}
	metadata, err := inspectSortedPosting(output)
	if err != nil {
		t.Fatal(err)
	}
	if metadata.rows != 131072 || metadata.rowGroups < 2 {
		t.Fatalf("unexpected sorted output: rows=%d row_groups=%d", metadata.rows, metadata.rowGroups)
	}
	var rows, distinct int64
	if err = database.QueryRow(`SELECT count(*), count(DISTINCT record_id) FROM read_parquet(?)`, output).Scan(&rows, &distinct); err != nil {
		t.Fatal(err)
	}
	if rows != 131072 || distinct != rows {
		t.Fatalf("rewrite changed row membership: rows=%d distinct_record_ids=%d", rows, distinct)
	}
}

func TestSortPostingParquetRangesPreservesRowsAndDisjointBounds(t *testing.T) {
	temporary := t.TempDir()
	database, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	input := filepath.Join(temporary, "input.parquet")
	if _, err = database.Exec(`COPY (
		SELECT md5(i::VARCHAR) value_digest,'string' value_type,'devices' collection,
		'owner' field_id,i::VARCHAR record_id,i record_revision
		FROM range(262145) rows(i)
	) TO ` + sqlLiteral(input) + ` (FORMAT PARQUET, ROW_GROUP_SIZE 8192)`); err != nil {
		t.Fatal(err)
	}
	outputs, err := sortPostingParquetRanges(context.Background(), temporary, []string{input}, sortedPostingRowGroupV2)
	if err != nil || len(outputs) != 16 {
		t.Fatal("range sort", len(outputs), err)
	}
	var total int64
	var previous []byte
	for _, output := range outputs {
		metadata, inspectErr := inspectSortedPosting(output)
		if inspectErr != nil || previous != nil && bytes.Compare(previous, metadata.lower) > 0 || metadata.maxRows > sortedPostingRowGroupV2 {
			t.Fatal("range invariant", output, inspectErr)
		}
		total += metadata.rows
		previous = metadata.upper
	}
	if total != 262145 {
		t.Fatal("range sort changed rows", total)
	}
}

func TestSortPostingParquetV2RowGroupBound(t *testing.T) {
	// Include incomplete final groups: a power-of-two-only fixture misses an
	// ordered COPY batch accepted up to one vector beyond the target size.
	for _, count := range []int{6143, 6144, 6145, 8191, 8192, 8193, 10000, 16383, 16384, 20000, 65537} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			dir := t.TempDir()
			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			input, output := filepath.Join(dir, "input.parquet"), filepath.Join(dir, "sorted.parquet")
			if _, err = db.Exec(`COPY (SELECT md5(i::VARCHAR) value_digest,
				'string' value_type,'devices' collection,'owner' field_id,
				i::VARCHAR record_id,i record_revision FROM range(?) rows(i)) TO `+sqlLiteral(input)+` (FORMAT PARQUET)`, count); err != nil {
				t.Fatal(err)
			}
			for _, threads := range []int{1, 2} {
				output = filepath.Join(dir, fmt.Sprintf("sorted-%d.parquet", threads))
				if err = sortPostingParquetThreads(context.Background(), dir, []string{input}, output, threads, sortedPostingInitialSpillGiB, sortedPostingRowGroupV2); err != nil {
					t.Fatal(err)
				}
				metadata, err := inspectSortedPosting(output)
				if err != nil {
					t.Fatal(err)
				}
				if metadata.rows != int64(count) || metadata.maxRows > sortedPostingRowGroupV2 {
					t.Fatalf("rows=%d max_row_group=%d; want rows=%d and max<=%d", metadata.rows, metadata.maxRows, count, sortedPostingRowGroupV2)
				}
				var differences int64
				if err = db.QueryRow(`SELECT count(*) FROM ((SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)) UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)))`, input, output, output, input).Scan(&differences); err != nil || differences != 0 {
					t.Fatal("sorted output changed row membership", differences, err)
				}
			}
		})
	}
}
