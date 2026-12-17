package lakemaintenance

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
	_ "github.com/duckdb/duckdb-go/v2"
)

const (
	sortedPostingPathV1     = "/data/postings-sorted-v1/"
	sortedPostingPathV2     = "/data/postings-sorted-v2/"
	sortedPostingRowGroupV1 = 65536
	sortedPostingRowGroupV2 = 8192
)

const (
	sortedPostingInitialSpillGiB = 8
	sortedPostingRetrySpillGiB   = 8
)

func isSortedPostingLayout(layout string) bool {
	return layout == PostingSortedDataLayoutV1 || layout == PostingSortedDataLayoutV2
}

func sortedPostingPolicy(layout string) (string, int, error) {
	switch layout {
	case PostingSortedDataLayoutV1:
		return sortedPostingPathV1, sortedPostingRowGroupV1, nil
	case PostingSortedDataLayoutV2:
		return sortedPostingPathV2, sortedPostingRowGroupV2, nil
	default:
		return "", 0, errors.New("unknown sorted posting layout")
	}
}

// planDataCompaction preserves the upstream planner for every established
// layout. The sorted posting migration additionally admits a single unsorted
// file: one large legacy file is precisely what must be rewritten, not a noop.
func planDataCompaction(tasks []table.FileScanTask, layout compaction.Config, dataLayout string, digestFieldID ...int) (compaction.Plan, error) {
	if !isSortedPostingLayout(dataLayout) {
		return layout.PlanCompaction(tasks)
	}
	targetPath, _, err := sortedPostingPolicy(dataLayout)
	if err != nil {
		return compaction.Plan{}, err
	}
	tasks, err = deduplicateSortedPostingTasks(tasks)
	if err != nil {
		return compaction.Plan{}, err
	}
	byPartition := map[string][]table.FileScanTask{}
	legacy := false
	for _, task := range tasks {
		key, err := partitionKey(task.File)
		if err != nil {
			return compaction.Plan{}, err
		}
		if !strings.Contains(task.File.FilePath(), targetPath) {
			legacy = true
		}
		byPartition[key] = append(byPartition[key], task)
	}
	plan := compaction.Plan{TotalInputFiles: len(tasks)}
	for key, grouped := range byPartition {
		if legacy {
			filtered := grouped[:0]
			for _, task := range grouped {
				if !strings.Contains(task.File.FilePath(), targetPath) {
					filtered = append(filtered, task)
				}
			}
			grouped = filtered
		} else {
			if len(digestFieldID) != 1 || len(grouped) < 2 {
				continue
			}
			overlaps, err := sortedPostingRangesOverlap(grouped, digestFieldID[0])
			if err != nil {
				return compaction.Plan{}, err
			}
			if !overlaps {
				// Sorted does not mean well packed. Consolidate adjacent tiny
				// ranges without pulling a healthy file into the rewrite.
				_, rowGroupRows, _ := sortedPostingPolicy(dataLayout)
				plan.Groups = append(plan.Groups, smallDisjointPostingGroups(grouped, key,
					digestFieldID[0], layout.MinFileSizeBytes, int64(rowGroupRows))...)
				continue
			}
		}
		if len(grouped) == 0 {
			continue
		}
		var total int64
		for _, task := range grouped {
			total += task.File.FileSizeBytes()
		}
		plan.Groups = append(plan.Groups, compaction.Group{PartitionKey: key, Tasks: grouped, TotalSizeBytes: total})
	}
	return plan, nil
}

// Pack at most one row group's worth of adjacent disjoint files. This is a
// scheduling bound, not a data cap. It lets tiny generations converge to one
// file, without repeatedly merging already-full sorted ranges or requiring
// more sort memory as the table grows. The executor's IO budgets still apply.
func smallDisjointPostingGroups(tasks []table.FileScanTask, key string, fieldID int, maxBytes, maxRows int64) []compaction.Group {
	tasks = append([]table.FileScanTask(nil), tasks...)
	sort.Slice(tasks, func(i, j int) bool {
		return bytes.Compare(tasks[i].File.LowerBoundValues()[fieldID], tasks[j].File.LowerBoundValues()[fieldID]) < 0
	})
	var groups []compaction.Group
	var run []table.FileScanTask
	var size, rows int64
	flush := func() {
		if len(run) > 1 {
			groups = append(groups, compaction.Group{PartitionKey: key, Tasks: run, TotalSizeBytes: size})
		}
		run, size, rows = nil, 0, 0
	}
	for _, task := range tasks {
		f := task.File
		if f.FileSizeBytes() <= 0 || f.Count() <= 0 || f.FileSizeBytes() >= maxBytes || f.Count() >= maxRows {
			flush()
			continue
		}
		if f.FileSizeBytes() > maxBytes-size || f.Count() > maxRows-rows {
			flush()
		}
		run = append(run, task)
		size += f.FileSizeBytes()
		rows += f.Count()
	}
	flush()
	return groups
}

// Bounded selection must take a contiguous prefix of disjoint ranges. Choosing
// arbitrary small files around an unselected range would create new overlap.
// Overlapping generations retain the established widest-range-first policy.
func sortPostingCompactionTasks(tasks []table.FileScanTask, fieldID int) error {
	overlaps, err := sortedPostingRangesOverlap(tasks, fieldID)
	if err != nil {
		return err
	}
	sort.Slice(tasks, func(i, j int) bool {
		if !overlaps {
			return bytes.Compare(tasks[i].File.LowerBoundValues()[fieldID], tasks[j].File.LowerBoundValues()[fieldID]) < 0
		}
		return sortedPostingTaskLess(tasks[i], tasks[j], fieldID)
	})
	return nil
}

// The upstream Iceberg scan can surface the same immutable path through more
// than one live manifest after a replace snapshot. Iceberg file identity is the
// object path, and Rewrite rejects repeated delete paths. Canonicalize that
// planner artifact before any payload read while treating conflicting metadata
// for one path as catalog corruption rather than guessing.
func deduplicateSortedPostingTasks(tasks []table.FileScanTask) ([]table.FileScanTask, error) {
	seen := make(map[string]int, len(tasks))
	out := make([]table.FileScanTask, 0, len(tasks))
	for _, task := range tasks {
		path := task.File.FilePath()
		index, found := seen[path]
		if !found {
			seen[path] = len(out)
			out = append(out, task)
			continue
		}
		previous := out[index]
		if previous.File.FileSizeBytes() != task.File.FileSizeBytes() ||
			previous.File.Count() != task.File.Count() ||
			fmt.Sprint(previous.File.Partition()) != fmt.Sprint(task.File.Partition()) {
			return nil, fmt.Errorf("sorted posting scan has conflicting metadata for active data file %q", path)
		}
		// Repeated scan tasks may carry different applicable delete files.
		// Deduplicating the data path must not discard either set of deletes.
		deletes := append([]iceberg.DataFile(nil), previous.DeleteFiles...)
		byPath := map[string]iceberg.DataFile{}
		for _, d := range deletes {
			byPath[d.FilePath()] = d
		}
		for _, d := range task.DeleteFiles {
			if old, ok := byPath[d.FilePath()]; ok {
				if old.Count() != d.Count() || old.FileSizeBytes() != d.FileSizeBytes() {
					return nil, errors.New("sorted posting scan has conflicting position-delete metadata")
				}
				continue
			}
			byPath[d.FilePath()] = d
			deletes = append(deletes, d)
		}
		out[index].DeleteFiles = deletes
	}
	return out, nil
}

func sortedPostingBounds(task table.FileScanTask, fieldID int) ([]byte, []byte, error) {
	lower := task.File.LowerBoundValues()[fieldID]
	upper := task.File.UpperBoundValues()[fieldID]
	valid := func(v []byte) bool {
		return len(v) == 64 && strings.Trim(string(v), "0123456789abcdef") == ""
	}
	if !valid(lower) || !valid(upper) || bytes.Compare(lower, upper) > 0 {
		return nil, nil, errors.New("sorted posting file lacks valid digest bounds")
	}
	return lower, upper, nil
}

func sortedPostingRangesOverlap(tasks []table.FileScanTask, fieldID int) (bool, error) {
	type bounds struct{ lower, upper []byte }
	ranges := make([]bounds, len(tasks))
	for i, task := range tasks {
		var err error
		ranges[i].lower, ranges[i].upper, err = sortedPostingBounds(task, fieldID)
		if err != nil {
			return false, err
		}
	}
	sort.Slice(ranges, func(i, j int) bool {
		if compared := bytes.Compare(ranges[i].lower, ranges[j].lower); compared != 0 {
			return compared < 0
		}
		return bytes.Compare(ranges[i].upper, ranges[j].upper) < 0
	})
	maximum := ranges[0].upper
	for _, current := range ranges[1:] {
		if bytes.Compare(current.lower, maximum) <= 0 {
			return true, nil
		}
		if bytes.Compare(current.upper, maximum) > 0 {
			maximum = current.upper
		}
	}
	return false, nil
}

func sortedPostingTaskLess(left, right table.FileScanTask, fieldID int) bool {
	llo, lhi, lerr := sortedPostingBounds(left, fieldID)
	rlo, rhi, rerr := sortedPostingBounds(right, fieldID)
	if lerr != nil || rerr != nil {
		return left.File.FilePath() < right.File.FilePath()
	}
	common := func(lo, hi []byte) int {
		for i := range lo {
			if lo[i] != hi[i] {
				return i
			}
		}
		return len(lo)
	}
	if lspan, rspan := common(llo, lhi), common(rlo, rhi); lspan != rspan {
		return lspan < rspan
	}
	return left.File.FilePath() < right.File.FilePath()
}

func partitionKey(file iceberg.DataFile) (string, error) {
	partition := file.Partition()
	if len(partition) != 1 {
		return "", errors.New("sorted posting layout requires one bucket partition")
	}
	for id, value := range partition {
		return fmt.Sprintf("%d=%v", id, value), nil
	}
	return "", errors.New("sorted posting layout lacks a partition")
}

func sqlLiteral(value string) string { return "'" + strings.ReplaceAll(value, "'", "''") + "'" }

func copyPostingInput(ctx context.Context, fs icebergio.IO, source, destination string) error {
	in, err := fs.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, &contextReader{ctx: ctx, r: in})
	return errors.Join(copyErr, out.Close())
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

type sortedPostingMetadata struct {
	rows      int64
	bytes     int64
	lower     []byte
	upper     []byte
	rowGroups int
	maxRows   int64
}

// inspectSortedPosting proves the property the query engine relies on. Equal
// adjacent bounds are legal because one digest may span a row-group boundary.
func inspectSortedPosting(path string) (sortedPostingMetadata, error) {
	var out sortedPostingMetadata
	input, err := os.Open(path)
	if err != nil {
		return out, err
	}
	defer input.Close()
	reader, err := parquetfile.NewParquetReader(input)
	if err != nil {
		return out, err
	}
	defer reader.Close()
	column := reader.MetaData().Schema.ColumnIndexByName("value_digest")
	if column < 0 || reader.NumRowGroups() == 0 || reader.NumRows() <= 0 {
		return out, errors.New("sorted posting output lacks value_digest rows")
	}
	var previousMax []byte
	for group := 0; group < reader.NumRowGroups(); group++ {
		if rows := reader.MetaData().RowGroup(group).NumRows(); rows > out.maxRows {
			out.maxRows = rows
		}
		chunk, chunkErr := reader.MetaData().RowGroup(group).ColumnChunk(column)
		if chunkErr != nil {
			return out, chunkErr
		}
		statistics, statsErr := chunk.Statistics()
		if statsErr != nil || statistics == nil || !statistics.HasMinMax() {
			return out, errors.Join(errors.New("sorted posting row group lacks value_digest bounds"), statsErr)
		}
		minimum, maximum := statistics.EncodeMin(), statistics.EncodeMax()
		if bytes.Compare(minimum, maximum) > 0 || previousMax != nil && bytes.Compare(previousMax, minimum) > 0 {
			return out, errors.New("sorted posting row groups are not monotonic")
		}
		if group == 0 {
			out.lower = bytes.Clone(minimum)
		}
		out.upper = bytes.Clone(maximum)
		previousMax = maximum
	}
	info, err := input.Stat()
	if err != nil {
		return out, err
	}
	out.rows, out.bytes, out.rowGroups = reader.NumRows(), info.Size(), reader.NumRowGroups()
	return out, nil
}

func sortedPostingDestination(tbl *table.Table, dataLayout string) (string, error) {
	targetPath, _, err := sortedPostingPolicy(dataLayout)
	if err != nil {
		return "", err
	}
	identity := make([]byte, 16)
	if _, err = rand.Read(identity); err != nil {
		return "", err
	}
	return strings.TrimRight(tbl.Location(), "/") + targetPath + hex.EncodeToString(identity) + ".parquet", nil
}

func uploadPostingOutput(fs icebergio.IO, source, destination string) error {
	writable, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		return errors.New("sorted posting object store is read-only")
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := writable.Create(destination)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	return errors.Join(copyErr, out.Close())
}

func sortPostingParquet(ctx context.Context, temporary string, inputs []string, output string, rowGroupSize int) error {
	err := sortPostingParquetThreads(ctx, temporary, inputs, output, 2, sortedPostingInitialSpillGiB, rowGroupSize)
	if err == nil || !retrySortedPostingWithOneThread(err) {
		return err
	}
	// Compressed partitions have materially different expanded widths. Both a
	// full spill envelope and DuckDB's fixed-memory allocation failure can be
	// reduced by dropping the second sort buffer. Retry the identical local
	// input with one thread under the same fixed spill envelope. Memory remains
	// unchanged. No object upload or Iceberg mutation has occurred.
	if removeErr := os.Remove(output); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return errors.Join(err, removeErr)
	}
	if removeErr := os.RemoveAll(filepath.Join(temporary, "spill")); removeErr != nil {
		return errors.Join(err, removeErr)
	}
	return sortPostingParquetThreads(ctx, temporary, inputs, output, 1, sortedPostingRetrySpillGiB, rowGroupSize)
}

func retrySortedPostingWithOneThread(err error) bool {
	if err == nil {
		return false
	}
	message := err.Error()
	return strings.Contains(message, "max_temp_directory_size") ||
		strings.Contains(message, "Out of Memory Error") ||
		strings.Contains(message, "could not allocate block")
}

func openPostingSortDB(ctx context.Context, temporary string, threads, spillGiB int) (*sql.DB, error) {
	database, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	database.SetMaxOpenConns(1)
	settings := []string{
		fmt.Sprintf("SET threads=%d", threads),
		"SET memory_limit='512MiB'",
		// Posting rows compress far more tightly than their sort keys. Keep
		// remote input and resident memory fixed while allowing bounded,
		// disposable local spill for the expanded representation.
		fmt.Sprintf("SET max_temp_directory_size='%dGiB'", spillGiB),
		"SET preserve_insertion_order=false",
		"SET temp_directory=" + sqlLiteral(filepath.Join(temporary, "spill")),
	}
	for _, statement := range settings {
		if _, err = database.ExecContext(ctx, statement); err != nil {
			database.Close()
			return nil, err
		}
	}
	return database, nil
}

func postingInputLiterals(inputs []string) string {
	literals := make([]string, len(inputs))
	for i, input := range inputs {
		literals[i] = sqlLiteral(input)
	}
	return strings.Join(literals, ",")
}

// DuckDB's ordered COPY may accept a batch up to one vector beyond its
// requested ROW_GROUP_SIZE (PhysicalBatchCopyToFile::CorrectSizeForBatch).
// Reserve that vector rather than treating the target as a strict ceiling.
// The physical footer validation before upload remains authoritative, including
// after a DuckDB upgrade. Both supported layouts are larger than one vector.
func postingSortTargetRows(maxRows int) int { return maxRows - 2048 }

func sortPostingParquetThreads(ctx context.Context, temporary string, inputs []string, output string, threads, spillGiB, rowGroupSize int) error {
	database, err := openPostingSortDB(ctx, temporary, threads, spillGiB)
	if err != nil {
		return err
	}
	defer database.Close()
	// Only this key participates in pruning. Secondary string keys materially
	// inflate spill and do not strengthen the monotonic range invariant; order
	// within one equal-digest run is deliberately unspecified.
	statement := fmt.Sprintf(`COPY (
		SELECT * FROM read_parquet([%s])
		ORDER BY value_digest
	) TO %s (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 9, ROW_GROUP_SIZE %d)`, postingInputLiterals(inputs), sqlLiteral(output), postingSortTargetRows(rowGroupSize))
	_, err = database.ExecContext(ctx, statement)
	return err
}

// sortPostingParquetRanges is the bounded fallback for a hash bucket whose
// expanded rows exceed even the one-thread spill envelope. Digest prefixes are
// disjoint ordered ranges, not arbitrary chunks, so file min/max statistics
// still prune a point probe to one output range.
func sortPostingParquetRanges(ctx context.Context, temporary string, inputs []string, rowGroupSize int) ([]string, error) {
	database, err := openPostingSortDB(ctx, temporary, 1, sortedPostingInitialSpillGiB)
	if err != nil {
		return nil, err
	}
	defer database.Close()
	literals := postingInputLiterals(inputs)
	rows, err := database.QueryContext(ctx, fmt.Sprintf(`SELECT DISTINCT substr(value_digest,1,1) prefix
FROM read_parquet([%s]) ORDER BY prefix`, literals))
	if err != nil {
		return nil, err
	}
	var prefixes []string
	for rows.Next() {
		var prefix string
		if err = rows.Scan(&prefix); err != nil || len(prefix) != 1 || !strings.Contains("0123456789abcdef", prefix) {
			rows.Close()
			return nil, errors.Join(errors.New("posting digest has invalid range prefix"), err)
		}
		prefixes = append(prefixes, prefix)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(prefixes) == 0 || len(prefixes) > 16 {
		return nil, errors.Join(errors.New("posting digest ranges unavailable"), err)
	}
	outputs := make([]string, 0, len(prefixes))
	for _, prefix := range prefixes {
		output := filepath.Join(temporary, "sorted-range-"+prefix+".parquet")
		statement := fmt.Sprintf(`COPY (
			SELECT * FROM read_parquet([%s])
			WHERE starts_with(value_digest,%s)
			ORDER BY value_digest
		) TO %s (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 9, ROW_GROUP_SIZE %d)`,
			literals, sqlLiteral(prefix), sqlLiteral(output), postingSortTargetRows(rowGroupSize))
		if _, err = database.ExecContext(ctx, statement); err != nil {
			return nil, err
		}
		outputs = append(outputs, output)
	}
	return outputs, nil
}

func sortPostingOutputs(ctx context.Context, temporary string, inputs []string, rowGroupSize int) ([]string, error) {
	output := filepath.Join(temporary, "sorted.parquet")
	err := sortPostingParquet(ctx, temporary, inputs, output, rowGroupSize)
	if err == nil {
		return []string{output}, nil
	}
	if !retrySortedPostingWithOneThread(err) {
		return nil, err
	}
	if removeErr := os.Remove(output); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return nil, errors.Join(err, removeErr)
	}
	if removeErr := os.RemoveAll(filepath.Join(temporary, "spill")); removeErr != nil {
		return nil, errors.Join(err, removeErr)
	}
	outputs, rangeErr := sortPostingParquetRanges(ctx, temporary, inputs, rowGroupSize)
	if rangeErr != nil {
		return nil, errors.Join(err, rangeErr)
	}
	return outputs, nil
}

func sortPostingRangeOutputs(ctx context.Context, temporary string, inputs []string, rowGroupSize int) ([]string, error) {
	return sortPostingParquetRanges(ctx, temporary, inputs, rowGroupSize)
}

func executeSortedPostingCompaction(ctx context.Context, tbl *table.Table, group table.CompactionTaskGroup, dataLayout string) (table.CompactionGroupResult, error) {
	var out table.CompactionGroupResult
	targetPath, rowGroupSize, err := sortedPostingPolicy(dataLayout)
	if err != nil {
		return out, err
	}
	if len(group.Tasks) == 0 {
		return out, errors.New("sorted posting compaction has no inputs")
	}
	partition := group.Tasks[0].File.Partition()
	var expectedRows int64
	for _, task := range group.Tasks {
		if len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return out, errors.New("sorted posting compaction does not admit equality deletes or deletion vectors")
		}
		if fmt.Sprint(task.File.Partition()) != fmt.Sprint(partition) {
			return out, errors.New("sorted posting compaction crossed partitions")
		}
		expectedRows += task.File.Count()
		out.OldDataFiles = append(out.OldDataFiles, task.File)
		out.BytesBefore += task.File.FileSizeBytes()
	}
	temporary, err := os.MkdirTemp("", "jsonstorage-posting-sort-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(temporary)
	fs, err := tbl.FS(ctx)
	if err != nil {
		return out, err
	}
	inputs := make([]string, 0, len(group.Tasks))
	deleteCopies := map[string]string{}
	for i, task := range group.Tasks {
		input := filepath.Join(temporary, fmt.Sprintf("input-%03d.parquet", i))
		if err = copyPostingInput(ctx, fs, task.File.FilePath(), input); err != nil {
			return out, err
		}
		if len(task.DeleteFiles) > 0 {
			var deletes []string
			for _, d := range task.DeleteFiles {
				local, ok := deleteCopies[d.FilePath()]
				if !ok {
					local = filepath.Join(temporary, fmt.Sprintf("delete-%03d.parquet", len(deleteCopies)))
					if err = copyPostingInput(ctx, fs, d.FilePath(), local); err != nil {
						return out, err
					}
					deleteCopies[d.FilePath()] = local
				}
				deletes = append(deletes, local)
			}
			visible := filepath.Join(temporary, fmt.Sprintf("visible-%03d.parquet", i))
			n, e := filterPostingPositionDeletes(ctx, temporary, input, task.File.FilePath(), visible, deletes, task.File.Count())
			if e != nil {
				return out, e
			}
			expectedRows -= task.File.Count() - n
			if n == 0 {
				continue
			}
			input = visible
		}
		inputs = append(inputs, input)
	}
	// A fully deleted group removes its old files without publishing an empty
	// sorted file whose min/max bounds cannot be proven.
	if len(inputs) == 0 {
		return out, nil
	}
	consolidating := true
	for _, task := range group.Tasks {
		consolidating = consolidating && strings.Contains(task.File.FilePath(), targetPath)
	}
	var outputs []string
	if consolidating && expectedRows > int64(rowGroupSize) {
		outputs, err = sortPostingRangeOutputs(ctx, temporary, inputs, rowGroupSize)
	} else {
		outputs, err = sortPostingOutputs(ctx, temporary, inputs, rowGroupSize)
	}
	if err != nil {
		return out, err
	}
	metadata := make([]sortedPostingMetadata, len(outputs))
	var outputRows int64
	var previousMax []byte
	for i, output := range outputs {
		metadata[i], err = inspectSortedPosting(output)
		if err != nil || previousMax != nil && bytes.Compare(previousMax, metadata[i].lower) > 0 {
			return out, errors.Join(errors.New("sorted posting output ranges overlap"), err)
		}
		if dataLayout == PostingSortedDataLayoutV2 && metadata[i].maxRows > sortedPostingRowGroupV2 {
			return out, errors.New("sorted posting v2 output exceeds row-group bound")
		}
		outputRows += metadata[i].rows
		previousMax = metadata[i].upper
	}
	if outputRows != expectedRows {
		return out, errors.New("sorted posting rewrite changed row count")
	}
	field, found := tbl.Schema().FindFieldByName("value_digest")
	if !found {
		return out, errors.New("posting table lacks value_digest field")
	}
	for i, output := range outputs {
		destination, destinationErr := sortedPostingDestination(tbl, dataLayout)
		if destinationErr != nil {
			return out, destinationErr
		}
		if err = uploadPostingOutput(fs, output, destination); err != nil {
			return out, err
		}
		spec := tbl.Spec()
		if spec.NumFields() != 1 {
			return out, errors.New("posting rewrite requires one proven bucket")
		}
		bucket, ok := partition[spec.Field(0).FieldID].(int32)
		if !ok {
			return out, errors.New("posting rewrite lacks proven bucket")
		}
		data, metricsErr := partitionedBulkDataFile(ctx, tbl.Schema(), tbl.Spec(), tbl.Metadata().Properties(), BulkRegisterFile{Source: output, Rows: metadata[i].rows, Bytes: metadata[i].bytes, Partition: &bucket}, destination)
		if metricsErr != nil {
			return out, metricsErr
		}
		if !bytes.Equal(data.LowerBoundValues()[field.ID], metadata[i].lower) || !bytes.Equal(data.UpperBoundValues()[field.ID], metadata[i].upper) {
			return out, errors.New("posting rewrite footer digest bounds differ")
		}
		out.NewDataFiles = append(out.NewDataFiles, data)
		out.BytesAfter += metadata[i].bytes
	}
	return out, nil
}
