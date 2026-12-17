package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
)

const (
	membershipProjectionRowGroupRows = 8192
	membershipProjectionMemoryMiB    = 512
	membershipProjectionSpillMiB     = 8192
)

type MembershipProjectionBuildOptions struct {
	MemoryMiB    int
	SpillMiB     int
	Threads      int
	RowGroupRows int
	TempDir      string
	// CheckpointDir is an optional source-proof-bound directory for completed
	// digest ranges. A range is reused only after the same deep Parquet checks
	// applied to a newly built range pass. Partial files are never reusable.
	CheckpointDir string
	// CountSummaryCheckpoints optionally retains complete count units in bucket
	// storage. Membership range checkpoints use their existing local protocol.
	CountSummaryCheckpoints CountSummaryCheckpointStore
}

type MembershipProjectionArtifact struct {
	Path      string
	Rows      int64
	FileBytes int64
	SHA256    string
	RowGroups int
	Lower     string
	Upper     string
}

// BuildMembershipProjectionSet writes at most sixteen independently reduced
// digest-range objects. A range predicate is pushed into the source scan, bounding
// aggregate/sort spill to one sixteenth of the digest domain. Directory
// partitioning is physical only; digest_prefix is not stored as a column. The
// complete set becomes visible through one atomic rename.
func BuildMembershipProjectionSet(ctx context.Context, inputGlob, destination string, options MembershipProjectionBuildOptions) ([]MembershipProjectionArtifact, error) {
	options, err := normalizeMembershipProjectionOptions(options)
	if err != nil || inputGlob == "" || destination == "" {
		return nil, errors.Join(err, ErrEvidence)
	}
	if matches, globErr := filepath.Glob(inputGlob); globErr != nil || len(matches) == 0 {
		return nil, errors.Join(globErr, errors.New("membership projection has no input files"))
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return buildMembershipProjectionSet(ctx, db, `SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id FROM read_parquet(?)`,
		[]any{inputGlob}, destination, options)
}

// buildMembershipProjectionSet is shared by local-file qualification and the
// production protected-Iceberg builder. sourceSQL must return only the compact
// membership columns. It is executed once per disjoint first-nibble range; simple
// digest bounds are intentionally visible to DuckDB so sorted Parquet row groups
// and Iceberg file statistics can prune each reduction independently.
func buildMembershipProjectionSet(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	destination string, options MembershipProjectionBuildOptions) ([]MembershipProjectionArtifact, error) {
	if db == nil || sourceSQL == "" || destination == "" {
		return nil, ErrEvidence
	}
	if _, statErr := os.Stat(destination); !os.IsNotExist(statErr) {
		return nil, errors.New("membership projection destination already exists")
	}
	if err := os.MkdirAll(options.TempDir, 0o700); err != nil {
		return nil, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-set-build-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(private)
	outputRoot := filepath.Join(private, "projection")
	if err = os.Mkdir(outputRoot, 0o700); err != nil {
		return nil, err
	}
	if err = configureMembershipProjectionDB(ctx, db, options); err != nil {
		return nil, err
	}
	const digestAlphabet = "0123456789abcdef"
	artifacts := make([]MembershipProjectionArtifact, 0, len(digestAlphabet))
	for index := range digestAlphabet {
		artifact, buildErr := buildMembershipProjectionRange(ctx, db, sourceSQL, sourceArgs, outputRoot, options, index)
		if buildErr != nil {
			return nil, buildErr
		}
		if artifact != nil {
			artifacts = append(artifacts, *artifact)
		}
	}
	return finalizeMembershipProjectionOutput(ctx, outputRoot, destination, artifacts, options.RowGroupRows)
}

type membershipProjectionRangeResult struct {
	artifact *MembershipProjectionArtifact
	err      error
}

const membershipProjectionCheckpointVersion = "constructdb-membership-range-checkpoint-v1"

type membershipProjectionRangeCheckpoint struct {
	Version   string `json:"version"`
	Rows      int64  `json:"rows"`
	FileBytes int64  `json:"file_bytes"`
	SHA256    string `json:"sha256"`
	RowGroups int    `json:"row_groups"`
	Lower     string `json:"lower"`
	Upper     string `json:"upper"`
}

// buildMembershipProjectionSetParallel executes disjoint range reductions on
// independent configured engines. Memory and spill are divided across workers.
// Each connection reserves at least 256 MiB of the declared engine budget: the
// remote Iceberg/HTTP stack has material memory outside DuckDB's configured
// buffer pool, so a 128-MiB engine slice is not a safe container-capacity unit.
// Each range owns its output directory and spill path; publication remains one
// atomic directory rename after all ranges verify.
func buildMembershipProjectionSetParallel(ctx context.Context, open OpenDB, sourceSQL string, sourceArgs []any,
	destination string, options MembershipProjectionBuildOptions) ([]MembershipProjectionArtifact, error) {
	if open == nil || sourceSQL == "" || destination == "" {
		return nil, ErrEvidence
	}
	if _, statErr := os.Stat(destination); !os.IsNotExist(statErr) {
		return nil, errors.New("membership projection destination already exists")
	}
	if err := os.MkdirAll(options.TempDir, 0o700); err != nil {
		return nil, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-set-build-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(private)
	outputRoot := filepath.Join(private, "projection")
	if err = os.Mkdir(outputRoot, 0o700); err != nil {
		return nil, err
	}
	rangeRoot := outputRoot
	if options.CheckpointDir != "" {
		if err = os.MkdirAll(options.CheckpointDir, 0o700); err != nil {
			return nil, err
		}
		rangeRoot = options.CheckpointDir
	}
	workers := projectionWorkerCount(options, 16)
	if workers < 1 {
		return nil, ErrEvidence
	}
	workerOptions := options
	workerOptions.Threads = 1
	workerOptions.MemoryMiB = options.MemoryMiB / workers
	workerOptions.SpillMiB = options.SpillMiB / workers
	spillRoot, err := os.MkdirTemp(options.TempDir, ".membership-ranges-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(spillRoot)

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int, 16)
	results := make(chan membershipProjectionRangeResult, 16)
	for index := 0; index < 16; index++ {
		jobs <- index
	}
	close(jobs)
	var workerGroup sync.WaitGroup
	workerGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer workerGroup.Done()
			configured := workerOptions
			configured.TempDir = filepath.Join(spillRoot, fmt.Sprintf("worker-%d", worker))
			setupErr := os.MkdirAll(configured.TempDir, 0o700)
			var db *sql.DB
			if setupErr == nil {
				db, setupErr = open(workCtx)
			}
			if setupErr == nil {
				setupErr = configureMembershipProjectionDB(workCtx, db, configured)
			}
			for index := range jobs {
				if setupErr != nil {
					results <- membershipProjectionRangeResult{err: setupErr}
					continue
				}
				artifact, rangeErr := loadOrBuildMembershipProjectionRange(workCtx, db, sourceSQL, sourceArgs,
					rangeRoot, configured, index, options.CheckpointDir != "")
				results <- membershipProjectionRangeResult{artifact: artifact, err: rangeErr}
			}
			if db != nil {
				_ = db.Close()
			}
		}(worker)
	}
	artifacts := make([]MembershipProjectionArtifact, 0, 16)
	var buildErr error
	for index := 0; index < 16; index++ {
		result := <-results
		if result.err != nil && buildErr == nil {
			buildErr = result.err
			cancel()
		}
		if result.artifact != nil {
			artifacts = append(artifacts, *result.artifact)
		}
	}
	workerGroup.Wait()
	if buildErr != nil {
		return nil, buildErr
	}
	if options.CheckpointDir != "" {
		artifacts, err = stageMembershipProjectionRanges(outputRoot, artifacts)
		if err != nil {
			return nil, err
		}
	}
	return finalizeMembershipProjectionOutput(ctx, outputRoot, destination, artifacts, options.RowGroupRows)
}

func loadOrBuildMembershipProjectionRange(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	outputRoot string, options MembershipProjectionBuildOptions, index int, reuse bool) (*MembershipProjectionArtifact, error) {
	const digestAlphabet = "0123456789abcdef"
	if db == nil || index < 0 || index >= len(digestAlphabet) {
		return nil, ErrEvidence
	}
	dir := filepath.Join(outputRoot, "digest_prefix="+string(digestAlphabet[index]))
	path := filepath.Join(dir, "membership.parquet")
	if reuse {
		if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
			checkpoint, checkpointErr := loadMembershipProjectionRangeCheckpoint(dir)
			artifact, inspectErr := inspectMembershipProjection(ctx, db, path, options.RowGroupRows)
			if checkpointErr == nil && inspectErr == nil && artifact.Rows > 0 && artifact.Lower[0] == digestAlphabet[index] &&
				artifact.Upper[0] == digestAlphabet[index] && checkpoint.matches(artifact) {
				return &artifact, nil
			}
			// Lease loss or a caller deadline is not evidence that immutable local
			// bytes changed. Preserve the completed range so the next turn can
			// verify it from the beginning. Only a conclusive checkpoint/Parquet
			// mismatch is disposable rebuildable scratch.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, errors.Join(checkpointErr, inspectErr, ctxErr)
			}
			if removeErr := os.RemoveAll(dir); removeErr != nil {
				return nil, errors.Join(checkpointErr, inspectErr, removeErr)
			}
		} else if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		// A canceled COPY can leave only the range directory and its .partial
		// file. Neither is reusable evidence. Remove that private, source-bound
		// scratch before rebuilding; completed ranges always have a regular final
		// Parquet file plus a deep-verifiable checkpoint.
		if _, statErr := os.Lstat(dir); statErr == nil {
			if removeErr := os.RemoveAll(dir); removeErr != nil {
				return nil, removeErr
			}
		} else if !os.IsNotExist(statErr) {
			return nil, statErr
		}
	}
	artifact, err := buildMembershipProjectionRange(ctx, db, sourceSQL, sourceArgs, outputRoot, options, index)
	if err == nil && reuse && artifact != nil {
		err = writeMembershipProjectionRangeCheckpoint(dir, *artifact)
	}
	return artifact, err
}

func (c membershipProjectionRangeCheckpoint) matches(artifact MembershipProjectionArtifact) bool {
	return c.Version == membershipProjectionCheckpointVersion && c.Rows == artifact.Rows &&
		c.FileBytes == artifact.FileBytes && c.SHA256 == artifact.SHA256 && c.RowGroups == artifact.RowGroups &&
		c.Lower == artifact.Lower && c.Upper == artifact.Upper
}

func loadMembershipProjectionRangeCheckpoint(dir string) (membershipProjectionRangeCheckpoint, error) {
	var checkpoint membershipProjectionRangeCheckpoint
	wire, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	if err != nil {
		return checkpoint, err
	}
	if err = json.Unmarshal(wire, &checkpoint); err != nil || checkpoint.Version != membershipProjectionCheckpointVersion ||
		checkpoint.Rows < 1 || checkpoint.FileBytes < 1 || len(checkpoint.SHA256) != 64 || checkpoint.RowGroups < 1 ||
		len(checkpoint.Lower) != 64 || len(checkpoint.Upper) != 64 {
		return checkpoint, errors.Join(err, ErrEvidence)
	}
	return checkpoint, nil
}

func writeMembershipProjectionRangeCheckpoint(dir string, artifact MembershipProjectionArtifact) error {
	checkpoint := membershipProjectionRangeCheckpoint{Version: membershipProjectionCheckpointVersion,
		Rows: artifact.Rows, FileBytes: artifact.FileBytes, SHA256: artifact.SHA256,
		RowGroups: artifact.RowGroups, Lower: artifact.Lower, Upper: artifact.Upper}
	wire, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	wire = append(wire, '\n')
	partial := filepath.Join(dir, "checkpoint.json.partial")
	path := filepath.Join(dir, "checkpoint.json")
	if err = os.Remove(partial); err != nil && !os.IsNotExist(err) {
		return err
	}
	file, err := os.OpenFile(partial, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	written, writeErr := file.Write(wire)
	closeErr := errors.Join(file.Sync(), file.Close())
	if writeErr != nil || closeErr != nil || written != len(wire) {
		_ = os.Remove(partial)
		return errors.Join(writeErr, closeErr, ErrEvidence)
	}
	return os.Rename(partial, path)
}

// stageMembershipProjectionRanges gives the publishable plan its own immutable
// object set. Checkpoints remain rebuildable scratch and can survive a failed or
// timed-out publication attempt without becoming catalog state.
func stageMembershipProjectionRanges(outputRoot string, artifacts []MembershipProjectionArtifact) ([]MembershipProjectionArtifact, error) {
	staged := make([]MembershipProjectionArtifact, len(artifacts))
	for index, artifact := range artifacts {
		prefix := artifact.Lower[:1]
		dir := filepath.Join(outputRoot, "digest_prefix="+prefix)
		if err := os.Mkdir(dir, 0o700); err != nil {
			return nil, err
		}
		destination := filepath.Join(dir, "membership.parquet")
		if err := linkOrCopyMembershipArtifact(artifact.Path, destination, artifact.FileBytes); err != nil {
			return nil, err
		}
		artifact.Path = destination
		staged[index] = artifact
	}
	return staged, nil
}

func linkOrCopyMembershipArtifact(source, destination string, expectedBytes int64) error {
	if err := os.Link(source, destination); err == nil {
		return nil
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	output, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = input.Close()
		return err
	}
	written, copyErr := io.Copy(output, input)
	closeErr := errors.Join(output.Sync(), output.Close(), input.Close())
	if copyErr != nil || closeErr != nil || written != expectedBytes {
		_ = os.Remove(destination)
		return errors.Join(copyErr, closeErr, fmt.Errorf("membership checkpoint copy bytes=%d want=%d", written, expectedBytes))
	}
	return nil
}

func buildMembershipProjectionRange(ctx context.Context, db *sql.DB, sourceSQL string, sourceArgs []any,
	outputRoot string, options MembershipProjectionBuildOptions, index int) (*MembershipProjectionArtifact, error) {
	const digestAlphabet = "0123456789abcdef"
	if db == nil || index < 0 || index >= len(digestAlphabet) {
		return nil, ErrEvidence
	}
	prefix := digestAlphabet[index]
	lower, upper := string(prefix), "g"
	if index+1 < len(digestAlphabet) {
		upper = string(digestAlphabet[index+1])
	}
	dir := filepath.Join(outputRoot, "digest_prefix="+lower)
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "membership.parquet")
	partial := path + ".partial"
	if err := os.Remove(partial); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	statement := `COPY (
SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
FROM (` + sourceSQL + `) membership_source
WHERE value_digest>=? AND value_digest<?
GROUP BY tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
ORDER BY value_digest,value_type,collection,field_id,tenant,namespace,digest_key_id
) TO '` + membershipSQLString(partial) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, options.RowGroupRows)
	args := append(append(make([]any, 0, len(sourceArgs)+2), sourceArgs...), lower, upper)
	if _, err := db.ExecContext(ctx, statement, args...); err != nil {
		return nil, withBackgroundStage("membership_range_reduce", err)
	}
	var rows int64
	if err := db.QueryRowContext(ctx, `SELECT count(*)::BIGINT FROM read_parquet(?)`, partial).Scan(&rows); err != nil {
		return nil, err
	}
	if rows == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, err
		}
		return nil, nil
	}
	artifact, err := inspectMembershipProjection(ctx, db, partial, options.RowGroupRows)
	if err != nil || artifact.Rows != rows || artifact.Lower[0] != prefix || artifact.Upper[0] != prefix {
		return nil, withBackgroundStage("membership_range_verify", errors.Join(err, ErrEvidence))
	}
	if err = os.Rename(partial, path); err != nil {
		return nil, err
	}
	artifact.Path = path
	return &artifact, nil
}

func finalizeMembershipProjectionOutput(ctx context.Context, outputRoot, destination string, artifacts []MembershipProjectionArtifact, rowGroupRows int) ([]MembershipProjectionArtifact, error) {
	// All ranges were successfully evaluated. An empty result is a complete
	// generation, not missing evidence. Publish a schema-bearing, hashed empty
	// file so replace_all removes the previous memberships through the same
	// source-fenced Iceberg publication path as a nonempty generation.
	if len(artifacts) == 0 {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		defer db.Close()
		path := filepath.Join(outputRoot, "empty.parquet")
		_, err = db.ExecContext(ctx, `COPY (SELECT ''::VARCHAR AS tenant,''::VARCHAR AS namespace,
''::VARCHAR AS collection,''::VARCHAR AS field_id,''::VARCHAR AS value_type,
''::VARCHAR AS value_digest,''::VARCHAR AS digest_key_id WHERE false) TO '`+membershipSQLString(path)+`' (FORMAT PARQUET,COMPRESSION ZSTD)`)
		if err != nil {
			return nil, err
		}
		artifact, err := inspectMembershipProjection(ctx, db, path, rowGroupRows)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, artifact)
	}
	if len(artifacts) == 0 || len(artifacts) > 16 {
		return nil, fmt.Errorf("membership projection emitted %d range objects", len(artifacts))
	}
	if _, err := validMembershipArtifacts(artifacts); err != nil {
		return nil, err
	}
	if err := os.Rename(outputRoot, destination); err != nil {
		return nil, err
	}
	for i := range artifacts {
		relative, relErr := filepath.Rel(outputRoot, artifacts[i].Path)
		if relErr != nil || strings.HasPrefix(relative, "..") {
			return nil, errors.Join(relErr, ErrEvidence)
		}
		artifacts[i].Path = filepath.Join(destination, relative)
	}
	sort.Slice(artifacts, func(i, j int) bool { return artifacts[i].Lower < artifacts[j].Lower })
	return artifacts, nil
}

func configureMembershipProjectionDB(ctx context.Context, db *sql.DB, options MembershipProjectionBuildOptions) error {
	settings := []string{
		fmt.Sprintf("SET threads=%d", options.Threads),
		fmt.Sprintf("SET memory_limit='%dMiB'", options.MemoryMiB),
		fmt.Sprintf("SET max_temp_directory_size='%dMiB'", options.SpillMiB),
		"SET temp_directory='" + membershipSQLString(options.TempDir) + "'",
		"SET preserve_insertion_order=false",
	}
	for _, setting := range settings {
		if _, err := db.ExecContext(ctx, setting); err != nil {
			return err
		}
	}
	return nil
}

// Both memory and spill are aggregate lane budgets. Do not turn a qualified
// 8-GiB spill envelope into eight 1-GiB engines just because RAM permits eight
// workers. Smaller explicitly configured envelopes still run one bounded worker;
// parallelism requires reserving the normal spill allowance for every worker.
func projectionWorkerCount(options MembershipProjectionBuildOptions, units int) int {
	if options.MemoryMiB < 128 || options.SpillMiB < 1 || units < 1 || options.Threads < 1 {
		return 0
	}
	// Normalization permits a 128-MiB serial engine. Parallel reduction still
	// reserves 256 MiB per worker; rejecting the valid serial profile here would
	// make a small integrated build fail before it reads any source data.
	return min(options.Threads, max(1, options.MemoryMiB/256), max(1, options.SpillMiB/membershipProjectionSpillMiB), units)
}

func normalizeMembershipProjectionOptions(options MembershipProjectionBuildOptions) (MembershipProjectionBuildOptions, error) {
	if options.MemoryMiB == 0 {
		options.MemoryMiB = membershipProjectionMemoryMiB
	}
	if options.SpillMiB == 0 {
		options.SpillMiB = membershipProjectionSpillMiB
	}
	if options.Threads == 0 {
		options.Threads = 1
	}
	if options.RowGroupRows == 0 {
		options.RowGroupRows = membershipProjectionRowGroupRows
	}
	if options.CheckpointDir != "" {
		options.CheckpointDir = filepath.Clean(options.CheckpointDir)
		if !filepath.IsAbs(options.CheckpointDir) || options.CheckpointDir == string(filepath.Separator) {
			return options, errors.New("invalid membership projection checkpoint directory")
		}
	}
	if options.MemoryMiB < 128 || options.MemoryMiB > 4096 || options.SpillMiB < options.MemoryMiB || options.SpillMiB > 65536 ||
		options.Threads < 1 || options.Threads > 8 || options.RowGroupRows < 2048 || options.RowGroupRows > 131072 || options.TempDir == "" {
		return options, errors.New("invalid membership projection build options")
	}
	return options, nil
}

// BuildMembershipProjection creates one exact, globally digest-ordered local
// Parquet artifact from an exact set of downloaded record-posting files. The
// caller owns source-cut validation and Iceberg publication. The build is local,
// bounded by DuckDB memory/spill settings, and the destination appears only after
// the artifact has passed row, distinctness and monotonic row-group checks.
func BuildMembershipProjection(ctx context.Context, inputGlob, destination string, options MembershipProjectionBuildOptions) (MembershipProjectionArtifact, error) {
	var artifact MembershipProjectionArtifact
	options, err := normalizeMembershipProjectionOptions(options)
	if err != nil || inputGlob == "" || destination == "" {
		return artifact, errors.Join(err, ErrEvidence)
	}
	if matches, globErr := filepath.Glob(inputGlob); globErr != nil || len(matches) == 0 {
		return artifact, errors.Join(globErr, errors.New("membership projection has no input files"))
	}
	if _, statErr := os.Stat(destination); !os.IsNotExist(statErr) {
		return artifact, errors.New("membership projection destination already exists")
	}
	if err = os.MkdirAll(options.TempDir, 0o700); err != nil {
		return artifact, err
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".membership-build-")
	if err != nil {
		return artifact, err
	}
	defer os.RemoveAll(private)
	partial := filepath.Join(private, "membership.parquet")

	db, err := sql.Open("duckdb", "")
	if err != nil {
		return artifact, err
	}
	defer db.Close()
	settings := []string{
		fmt.Sprintf("SET threads=%d", options.Threads),
		fmt.Sprintf("SET memory_limit='%dMiB'", options.MemoryMiB),
		fmt.Sprintf("SET max_temp_directory_size='%dMiB'", options.SpillMiB),
		"SET temp_directory='" + membershipSQLString(options.TempDir) + "'",
		"SET preserve_insertion_order=false",
	}
	for _, statement := range settings {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			return artifact, err
		}
	}
	statement := `COPY (
SELECT tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
FROM read_parquet(?)
GROUP BY tenant,namespace,collection,field_id,value_type,value_digest,digest_key_id
ORDER BY value_digest,value_type,collection,field_id,tenant,namespace,digest_key_id
) TO '` + membershipSQLString(partial) + fmt.Sprintf(`' (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE %d)`, options.RowGroupRows)
	if _, err = db.ExecContext(ctx, statement, inputGlob); err != nil {
		return artifact, err
	}
	artifact, err = inspectMembershipProjection(ctx, db, partial, options.RowGroupRows)
	if err != nil {
		return MembershipProjectionArtifact{}, err
	}
	if err = os.Rename(partial, destination); err != nil {
		return MembershipProjectionArtifact{}, err
	}
	artifact.Path = destination
	return artifact, nil
}

func membershipSQLString(value string) string { return strings.ReplaceAll(value, "'", "''") }

func inspectMembershipProjection(ctx context.Context, db *sql.DB, path string, maxRowGroupRows int) (MembershipProjectionArtifact, error) {
	rows, err := verifyProjectionOrderWithEmpty(ctx, path, []string{"value_digest", "value_type", "collection", "field_id", "tenant", "namespace", "digest_key_id"}, true)
	if err != nil {
		return MembershipProjectionArtifact{}, withBackgroundStage("membership_order_verify", err)
	}
	artifact, err := inspectMembershipProjectionEvidence(ctx, path, maxRowGroupRows)
	if err != nil || artifact.Rows != rows {
		return MembershipProjectionArtifact{}, errors.Join(err, fmt.Errorf("membership projection metadata rows=%d query rows=%d", artifact.Rows, rows))
	}
	return artifact, nil
}

// inspectMembershipProjectionEvidence verifies the immutable evidence recorded
// in a completed plan without repeating the build's global sort and distinct
// aggregate. Build publication is atomic only after inspectMembershipProjection
// has proved those semantic properties; the file digest locks that exact byte
// sequence for restart and publication recovery.
func inspectMembershipProjectionEvidence(ctx context.Context, path string, maxRowGroupRows int) (MembershipProjectionArtifact, error) {
	var artifact MembershipProjectionArtifact
	artifact.Path = path
	if err := ctx.Err(); err != nil {
		return artifact, err
	}
	input, err := os.Open(path)
	if err != nil {
		return artifact, err
	}
	reader, err := parquetfile.NewParquetReader(input)
	if err != nil {
		input.Close()
		return artifact, err
	}
	column := reader.MetaData().Schema.ColumnIndexByName("value_digest")
	if column < 0 {
		reader.Close()
		return artifact, errors.New("membership projection lacks digest row groups")
	}
	artifact.Rows = reader.NumRows()
	if artifact.Rows < 0 || (artifact.Rows == 0) != (reader.NumRowGroups() == 0) {
		reader.Close()
		return artifact, errors.New("membership projection lacks rows")
	}
	artifact.RowGroups = reader.NumRowGroups()
	var previous []byte
	for group := 0; group < reader.NumRowGroups(); group++ {
		rowGroup := reader.MetaData().RowGroup(group)
		if rowGroup.NumRows() > int64(maxRowGroupRows) {
			reader.Close()
			return artifact, errors.New("membership projection row group exceeds bound")
		}
		chunk, chunkErr := rowGroup.ColumnChunk(column)
		if chunkErr != nil {
			reader.Close()
			return artifact, errors.Join(chunkErr, errors.New("membership projection lacks digest bounds"))
		}
		statistics, statisticsErr := chunk.Statistics()
		if statisticsErr != nil || !statistics.HasMinMax() {
			reader.Close()
			return artifact, errors.Join(statisticsErr, errors.New("membership projection lacks digest bounds"))
		}
		lower, upper := statistics.EncodeMin(), statistics.EncodeMax()
		if len(lower) != 64 || len(upper) != 64 || string(lower) > string(upper) || previous != nil && string(previous) > string(lower) {
			reader.Close()
			return artifact, fmt.Errorf("membership projection row-group %d bounds are not monotonic: previous=%q lower=%q upper=%q", group, previous, lower, upper)
		}
		if group == 0 {
			artifact.Lower = string(lower)
		}
		artifact.Upper = string(upper)
		previous = append(previous[:0], upper...)
	}
	if err = reader.Close(); err != nil {
		return artifact, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return artifact, err
	}
	artifact.FileBytes = info.Size()
	file, err := os.Open(path)
	if err != nil {
		return artifact, err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	err = errors.Join(copyErr, file.Close())
	if err != nil {
		return artifact, err
	}
	artifact.SHA256 = hex.EncodeToString(hash.Sum(nil))
	return artifact, nil
}
