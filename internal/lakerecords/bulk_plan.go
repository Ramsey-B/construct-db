package lakerecords

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const bulkPlanVersion = "constructdb-bulk-plan-v1"

func bulkRecordPartition(id string, partitions int) int {
	digest := sha256.Sum256([]byte(id))
	return int(binary.LittleEndian.Uint64(digest[:8]) & uint64(partitions-1))
}

type BulkPlanOptions struct {
	// Partitions is an exact hash fanout. Increase it with input size to keep
	// MaxPartitionBytes fixed; it is not a maximum collection size.
	Partitions        int
	MaxPartitionBytes int64
	// Workers process independent hash partitions concurrently. Peak sort
	// memory is bounded by Workers * MaxPartitionBytes.
	Workers int
	Segment BulkSegmentOptions
}

type BulkPlan struct {
	Version        string                 `json:"version"`
	Collection     jsonprofile.Collection `json:"collection"`
	CreatedAt      time.Time              `json:"created_at"`
	InputRows      int64                  `json:"input_rows"`
	LiveRows       int64                  `json:"live_rows"`
	SupersededRows int64                  `json:"superseded_rows"`
	InputRawBytes  int64                  `json:"input_raw_bytes"`
	SpoolBytes     int64                  `json:"spool_bytes"`
	SpoolElapsedMS int64                  `json:"spool_elapsed_ms"`
	BuildElapsedMS int64                  `json:"build_elapsed_ms"`
	Partitions     int                    `json:"partitions"`
	Workers        int                    `json:"workers"`
	Segments       []BulkSegment          `json:"segments"`
}

type sequencedBulkInput struct {
	BulkInput
	sequence uint64
}

type spoolHeader struct {
	Sequence  uint64
	Revision  uint64
	RecordLen uint32
	OpLen     uint32
	RawLen    uint32
	Deleted   uint8
	_         [7]byte
}

func normalizeBulkPlanOptions(o BulkPlanOptions) (BulkPlanOptions, error) {
	if o.Partitions == 0 {
		o.Partitions = 64
	}
	if o.MaxPartitionBytes == 0 {
		o.MaxPartitionBytes = 256 << 20
	}
	if o.Workers == 0 {
		o.Workers = min(runtime.GOMAXPROCS(0), 8)
	}
	if o.Partitions < 1 || o.Partitions > 256 || o.Partitions&(o.Partitions-1) != 0 {
		return o, errors.New("bulk partitions must be a power of two between 1 and 256")
	}
	if o.MaxPartitionBytes < 1<<20 || o.MaxPartitionBytes > 2<<30 {
		return o, errors.New("bulk partition byte budget must be between 1 MiB and 2 GiB")
	}
	if o.Workers < 1 || o.Workers > 64 {
		return o, errors.New("bulk workers must be between 1 and 64")
	}
	o.Workers = min(o.Workers, o.Partitions)
	var err error
	o.Segment, err = normalizeBulkSegmentOptions(o.Segment)
	return o, err
}

// PrepareBulkImport converts an arbitrary operation stream into immutable,
// sorted, duplicate-free Parquet segments. Record IDs are hash partitioned, so
// all versions of an ID meet in one bounded partition. The manifest is written
// last and is the only valid handoff to an Iceberg committer.
func PrepareBulkImport(ctx context.Context, outputDir string, collection jsonprofile.Collection, source BulkSource, options BulkPlanOptions) (plan BulkPlan, resultErr error) {
	if err := collection.Validate(); err != nil {
		return plan, err
	}
	if source == nil || outputDir == "" {
		return plan, errors.New("bulk source and output directory are required")
	}
	options, err := normalizeBulkPlanOptions(options)
	if err != nil {
		return plan, err
	}
	if err = os.Mkdir(outputDir, 0o755); err != nil {
		return plan, fmt.Errorf("bulk output directory must be new: %w", err)
	}
	complete := false
	defer func() {
		if !complete {
			// This function created outputDir and never accepts an existing path.
			// Until manifest.json exists, every file in it is private staging.
			_ = os.RemoveAll(outputDir)
		}
	}()
	workDir, err := os.MkdirTemp(filepath.Dir(outputDir), ".bulk-spool-*")
	if err != nil {
		return plan, err
	}
	defer os.RemoveAll(workDir)

	type spool struct {
		file   *os.File
		writer *bufio.Writer
		bytes  int64
	}
	spools := make([]spool, options.Partitions)
	for i := range spools {
		spools[i].file, err = os.OpenFile(filepath.Join(workDir, fmt.Sprintf("part-%06d.bin", i)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return plan, err
		}
		spools[i].writer = bufio.NewWriterSize(spools[i].file, 64<<10)
	}
	closeSpools := func() error {
		var closeErr error
		for i := range spools {
			if spools[i].writer != nil {
				closeErr = errors.Join(closeErr, spools[i].writer.Flush())
				spools[i].writer = nil
			}
			if spools[i].file != nil {
				closeErr = errors.Join(closeErr, spools[i].file.Close())
				spools[i].file = nil
			}
		}
		return closeErr
	}
	defer closeSpools()
	validator := Store{limits: options.Segment.Limits}
	var sequence uint64
	spoolStarted := time.Now()
	err = source(ctx, func(input BulkInput) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if input.Revision < 1 {
			return errors.New("bulk revision must be positive")
		}
		m := Mutation{Key: jsonprofile.RecordKey{Collection: collection, RecordID: input.RecordID}, OperationID: input.OperationID, ExpectedRevision: input.Revision - 1, Delete: input.Deleted, Raw: input.Raw}
		if err := validator.validateMutation(m, input.RawValidated); err != nil {
			return err
		}
		sequence++
		partition := bulkRecordPartition(input.RecordID, options.Partitions)
		header := spoolHeader{Sequence: sequence, Revision: uint64(input.Revision), RecordLen: uint32(len(input.RecordID)), OpLen: uint32(len(input.OperationID)), RawLen: uint32(len(input.Raw))}
		if input.Deleted {
			header.Deleted = 1
		}
		before := spools[partition].bytes
		if err := binary.Write(spools[partition].writer, binary.LittleEndian, header); err != nil {
			return err
		}
		for _, value := range [][]byte{[]byte(input.RecordID), []byte(input.OperationID), input.Raw} {
			if _, err := spools[partition].writer.Write(value); err != nil {
				return err
			}
		}
		spools[partition].bytes = before + int64(binary.Size(header)+len(input.RecordID)+len(input.OperationID)+len(input.Raw))
		if spools[partition].bytes > options.MaxPartitionBytes {
			return fmt.Errorf("bulk partition %d exceeds %d bytes; increase partition fanout", partition, options.MaxPartitionBytes)
		}
		plan.InputRows++
		plan.InputRawBytes += int64(len(input.Raw))
		return nil
	})
	if closeErr := closeSpools(); err == nil {
		err = closeErr
	}
	if err != nil {
		return plan, err
	}
	plan.SpoolElapsedMS = time.Since(spoolStarted).Milliseconds()
	if plan.InputRows == 0 {
		return plan, errors.New("bulk import cannot be empty")
	}

	for partition := range spools {
		plan.SpoolBytes += spools[partition].bytes
	}
	type partitionResult struct {
		partition int
		segment   BulkSegment
		err       error
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	buildStarted := time.Now()
	jobs := make(chan int)
	results := make(chan partitionResult, options.Partitions)
	var workers sync.WaitGroup
	for range options.Workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for partition := range jobs {
				if workCtx.Err() != nil {
					return
				}
				spoolPath := filepath.Join(workDir, fmt.Sprintf("part-%06d.bin", partition))
				rows, e := readBulkSpool(spoolPath, spools[partition].bytes)
				// A spool partition is private preparation state. Once it has
				// been read completely, unlink it before sorting and writing its
				// Parquet replacement. This keeps scratch occupancy near the
				// input spool size instead of input spool plus the complete output
				// image. The bytes remain live in this worker until the segment is
				// durable; any later failure invalidates and removes outputDir, so
				// the deleted spool never weakens the atomic manifest handoff.
				if e == nil {
					e = os.Remove(spoolPath)
				}
				if e == nil {
					sort.Slice(rows, func(i, j int) bool {
						if rows[i].RecordID != rows[j].RecordID {
							return rows[i].RecordID < rows[j].RecordID
						}
						return rows[i].sequence < rows[j].sequence
					})
					var live []sequencedBulkInput
					live, e = latestBulkRows(rows)
					if e == nil {
						segmentPath := filepath.Join(outputDir, fmt.Sprintf("part-%06d.parquet", partition))
						var segment BulkSegment
						segment, e = WriteBulkSegment(workCtx, segmentPath, collection, sliceSequencedBulkSource(live), options.Segment)
						segment.Path = filepath.Base(segment.Path)
						results <- partitionResult{partition: partition, segment: segment, err: e}
						if e != nil {
							cancel()
						}
						continue
					}
				}
				results <- partitionResult{partition: partition, err: e}
				cancel()
			}
		}()
	}
	go func() {
		defer close(jobs)
		for partition := range spools {
			if spools[partition].bytes == 0 {
				continue
			}
			select {
			case jobs <- partition:
			case <-workCtx.Done():
				return
			}
		}
	}()
	go func() {
		workers.Wait()
		close(results)
	}()
	partitionSegments := make([]BulkSegment, options.Partitions)
	for result := range results {
		if result.err != nil && err == nil {
			err = result.err
		}
		partitionSegments[result.partition] = result.segment
	}
	if err != nil {
		return plan, err
	}
	plan.BuildElapsedMS = time.Since(buildStarted).Milliseconds()
	for _, segment := range partitionSegments {
		if segment.Rows == 0 {
			continue
		}
		plan.Segments = append(plan.Segments, segment)
		plan.LiveRows += segment.Rows
	}
	plan.Version = bulkPlanVersion
	plan.Collection = collection
	plan.CreatedAt = time.Now().UTC()
	plan.SupersededRows = plan.InputRows - plan.LiveRows
	plan.Partitions = options.Partitions
	plan.Workers = options.Workers
	manifest, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return plan, err
	}
	manifest = append(manifest, '\n')
	manifestPath := filepath.Join(outputDir, "manifest.json")
	if err = os.WriteFile(manifestPath+".partial", manifest, 0o600); err == nil {
		err = os.Rename(manifestPath+".partial", manifestPath)
	}
	if err != nil {
		return plan, err
	}
	complete = true
	return plan, nil
}

func readBulkSpool(path string, expectedBytes int64) ([]sequencedBulkInput, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 256<<10)
	estimatedRows := max(int64(1), expectedBytes/int64(binary.Size(spoolHeader{})+128))
	estimatedRows = min(estimatedRows, 1_000_000)
	rows := make([]sequencedBulkInput, 0, int(estimatedRows))
	var readBytes int64
	for {
		var header spoolHeader
		err = binary.Read(reader, binary.LittleEndian, &header)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if header.RecordLen == 0 || header.RecordLen > 4096 || header.OpLen == 0 || header.OpLen > 4096 || header.RawLen > jsonprofile.MaxRecordBytes || header.Revision == 0 || header.Revision > uint64(^uint64(0)>>1) || header.Deleted > 1 || (header.Deleted == 1 && header.RawLen != 0) {
			return nil, errors.New("invalid bulk spool header")
		}
		payload := make([]byte, int(header.RecordLen)+int(header.OpLen)+int(header.RawLen))
		if _, err = io.ReadFull(reader, payload); err != nil {
			return nil, err
		}
		recordEnd := int(header.RecordLen)
		opEnd := recordEnd + int(header.OpLen)
		rows = append(rows, sequencedBulkInput{BulkInput: BulkInput{RecordID: string(payload[:recordEnd]), Revision: int64(header.Revision), OperationID: string(payload[recordEnd:opEnd]), Deleted: header.Deleted == 1, Raw: payload[opEnd:], RawValidated: true}, sequence: header.Sequence})
		readBytes += int64(binary.Size(header) + len(payload))
	}
	if readBytes != expectedBytes {
		return nil, errors.New("bulk spool byte count mismatch")
	}
	return rows, nil
}

func latestBulkRows(rows []sequencedBulkInput) ([]sequencedBulkInput, error) {
	live := rows[:0]
	for first := 0; first < len(rows); {
		last := first + 1
		for last < len(rows) && rows[last].RecordID == rows[first].RecordID {
			previous, current := rows[last-1], rows[last]
			if current.Revision < previous.Revision {
				return nil, errors.New("bulk revisions decrease in source order")
			}
			if current.Revision == previous.Revision && (current.OperationID != previous.OperationID || current.Deleted != previous.Deleted || !bytes.Equal(current.Raw, previous.Raw)) {
				return nil, errors.New("different bulk operations claim the same revision")
			}
			last++
		}
		live = append(live, rows[last-1])
		first = last
	}
	return live, nil
}

func sliceSequencedBulkSource(input []sequencedBulkInput) BulkSource {
	return func(ctx context.Context, yield func(BulkInput) error) error {
		for _, row := range input {
			if err := yield(row.BulkInput); err != nil {
				return err
			}
		}
		return nil
	}
}
