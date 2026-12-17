package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

const bulkColumns = "tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete"

type BulkPublishResult struct {
	ManifestDigest     string `json:"manifest_digest"`
	Rows               int64  `json:"rows"`
	RawBytes           int64  `json:"raw_bytes"`
	Segments           int    `json:"segments"`
	PublishedCommits   int    `json:"published_commits"`
	ReconciledSegments int    `json:"reconciled_segments"`
	VerifiedDataFiles  int    `json:"verified_data_files"`
	Reconciled         bool   `json:"reconciled"`
	SnapshotID         int64  `json:"snapshot_id"`
	ElapsedMS          int64  `json:"elapsed_ms,omitempty"`
}

// Bulk registration bypasses ApplyBatch, which normally proposes a projection
// layout from the first mutations. Seed that same layout from a bounded prefix
// of verified local input. These observations nominate fields only. The normal
// artifact worker still proves exact coverage on the complete published cut.
func (s *Store) enrollBulkProjections(ctx context.Context, dir string, plan BulkPlan) error {
	if (s.scalarLimit == 0 && !s.subtreeEnabled) || len(plan.Segments) == 0 {
		return nil
	}
	table, err := s.table(plan.Collection)
	if err != nil {
		return err
	}
	db, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT record_id,revision,
 CASE WHEN octet_length(raw_bytes)<=65536 THEN raw_bytes END
 FROM read_parquet(?,file_row_number=true) WHERE file_row_number<32 AND NOT deleted ORDER BY file_row_number`, filepath.Join(dir, plan.Segments[0].Path))
	if err != nil {
		return err
	}
	var summaries []jsonprofile.Summary
	for rows.Next() {
		var id string
		var revision int64
		var raw []byte
		if err = rows.Scan(&id, &revision, &raw); err != nil {
			rows.Close()
			return err
		}
		if len(raw) == 0 {
			continue
		}
		p, err := jsonprofile.New(jsonprofile.Source{Collection: plan.Collection, Slice: id, Snapshot: fmt.Sprint(revision)}, s.limits)
		if err != nil {
			rows.Close()
			return err
		}
		_ = p.Observe(raw)
		summaries = append(summaries, p.Summary())
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(summaries) == 0 {
		return nil
	}
	if _, err = s.projectionLayout(ctx, tx, table, summaries); err != nil {
		return err
	}
	return tx.Commit()
}

func bulkSQLLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func (s *Store) configureBulkDB(ctx context.Context, db *sql.DB) error {
	// Bulk equality is set-based; preserving source order only retains additional
	// buffers and can make otherwise streamable multi-file inserts exceed the
	// fixed worker limit.
	_, err := db.ExecContext(ctx, fmt.Sprintf("SET memory_limit='%dMB'; SET max_temp_directory_size='%dMB'; SET preserve_insertion_order=false", s.bulkMemoryMiB, s.bulkTempMiB))
	return err
}

// compareBulkSource proves equality using the same SHA-256 evidence boundary as
// immutable segment verification. Both inputs have proved unique record IDs.
// Each side independently hashes every complete logical row, sorts only those
// fixed-width digests, and hashes their concatenation. This avoids a hash join
// whose optimizer may retain wide raw/profile BLOB state while preserving an
// exact-count plus cryptographic multiset comparison.
type bulkQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func compareBulkSource(ctx context.Context, q bulkQuerier, target, source string, expected int64) (bool, error) {
	var targetRows, sourceRows int64
	var targetDigest, sourceDigest string
	if err := q.QueryRowContext(ctx, bulkDigestQuery(target)).Scan(&targetRows, &targetDigest); err != nil {
		return false, err
	}
	if targetRows != expected {
		return false, nil
	}
	if err := q.QueryRowContext(ctx, bulkDigestQuery(source)).Scan(&sourceRows, &sourceDigest); err != nil {
		return false, err
	}
	return sourceRows == expected && targetDigest == sourceDigest, nil
}

func bulkDigestQuery(input string) string {
	return `SELECT count(*),sha256(encode(string_agg(row_digest,'' ORDER BY row_digest))) FROM (
 SELECT sha256(encode(CAST(to_json(struct_pack(
  tenant_id := tenant_id,collection_id := collection_id,record_id := record_id,
  revision := revision,operation_id := operation_id,deleted := deleted,
  content_hash := content_hash,raw_digest := sha256(raw_bytes),
  profile_digest := sha256(profile_json),projection_complete := projection_complete
 )) AS VARCHAR))) row_digest FROM ` + input + `)`
}

type bulkSegmentPublishResult struct {
	Reconciled bool
	SnapshotID int64
	DataFiles  int
	verified   *TableSnapshot // Only the independently checked native append path.
	headFiles  map[string]string
}

const (
	// Commit grouping is bounded by both file count and compressed staged bytes.
	// These are publication-work bounds, not import or collection limits.
	maxBulkCommitSegments  = 2
	maxBulkCommitFileBytes = int64(32 << 20)
)

func bulkCommitGroup(segments []BulkSegment) []BulkSegment {
	if len(segments) == 0 {
		return nil
	}
	var bytes int64
	end := 0
	for end < len(segments) && end < maxBulkCommitSegments {
		segmentBytes := segments[end].FileBytes
		if end > 0 && bytes+segmentBytes > maxBulkCommitFileBytes {
			break
		}
		bytes += segmentBytes
		end++
	}
	return segments[:end]
}

func (s *Store) bulkCommitGroup(segments []BulkSegment) []BulkSegment {
	if s.bulkRegister != nil {
		return segments
	}
	return bulkCommitGroup(segments)
}

func bulkSegmentsRows(segments []BulkSegment) int64 {
	var rows int64
	for _, segment := range segments {
		rows += segment.Rows
	}
	return rows
}

func bulkSegmentsSource(dir string, segments []BulkSegment) string {
	files := make([]bulkSnapshotFile, len(segments))
	for i, segment := range segments {
		files[i] = bulkSnapshotFile{Path: filepath.Join(dir, segment.Path), Rows: segment.Rows}
	}
	return bulkParquetFiles(files)
}

func bulkRegistrationOperation(segments []BulkSegment) string {
	h := sha256.New()
	for _, segment := range segments {
		_, _ = h.Write([]byte(segment.Path))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(segment.SHA256))
		_, _ = h.Write([]byte{0})
	}
	return "bulk_" + hex.EncodeToString(h.Sum(nil))
}

// publishBulkSegments commits a deterministic group as one Iceberg snapshot.
// Direct registration can publish the complete immutable plan without rewriting;
// the DuckDB fallback retains fixed file/byte group bounds. Segment checkpoints
// remain the restart/accounting unit in both cases.
func (s *Store) publishBulkSegments(ctx context.Context, dir string, collection jsonprofile.Collection, segments []BulkSegment, expectedBefore int64) (bulkSegmentPublishResult, error) {
	var result bulkSegmentPublishResult
	if len(segments) == 0 {
		return result, ErrEvidence
	}
	table, err := s.table(collection)
	if err != nil {
		return result, err
	}
	if s.load != nil {
		return s.publishBulkSegmentsSnapshot(ctx, dir, collection, segments, expectedBefore, table)
	}
	if len(segments) != 1 {
		return result, ErrEvidence
	}
	segment := segments[0]
	db, err := s.open(ctx)
	if err != nil {
		return result, err
	}
	defer db.Close()
	if err = s.configureBulkDB(ctx, db); err != nil {
		return result, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	source := "read_parquet(" + bulkSQLLiteral(filepath.Join(dir, segment.Path)) + ")"
	targetSegment := "(SELECT " + bulkColumns + " FROM " + table + " WHERE record_id IN (SELECT record_id FROM " + source + "))"
	var total, matching int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&total); err != nil {
		return result, err
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM "+targetSegment).Scan(&matching); err != nil {
		return result, err
	}
	if matching == 0 && total == expectedBefore {
		changed, execErr := tx.ExecContext(ctx, "INSERT INTO "+table+" ("+bulkColumns+") SELECT "+bulkColumns+" FROM "+source)
		if execErr != nil {
			return result, execErr
		}
		if rows, rowsErr := changed.RowsAffected(); rowsErr != nil || rows != segment.Rows {
			return result, fmt.Errorf("%w: bulk insert affected %d rows, expected %d (%v)", ErrEvidence, rows, segment.Rows, rowsErr)
		}
	} else if matching == segment.Rows && total == expectedBefore+segment.Rows {
		equal, compareErr := compareBulkSource(ctx, tx, targetSegment, source, segment.Rows)
		if compareErr != nil {
			return result, compareErr
		}
		if !equal {
			return result, ErrConflict
		}
		result.Reconciled = true
	} else {
		return result, ErrConflict
	}
	if err = tx.Commit(); err != nil {
		return result, fmt.Errorf("%w: %v", ErrUnknown, err)
	}

	// Verify through a fresh reader. With a catalog loader this is the exact
	// immutable Iceberg snapshot; isolated component callers use a fresh attached
	// catalog connection and still cannot rely on the writer transaction cache.
	verifyTarget := table
	var args []any
	if s.load != nil {
		physical, _ := tableName(collection)
		snapshot, loadErr := s.load(ctx, physical)
		if loadErr != nil || snapshot.SnapshotID == 0 {
			return result, fmt.Errorf("%w: published snapshot unavailable", ErrUnknown)
		}
		result.SnapshotID = snapshot.SnapshotID
		verifyTarget = "iceberg_scan(?,snapshot_from_id:=?)"
		args = []any{snapshot.MetadataLocation, snapshot.SnapshotID}
	}
	verifyDB, err := s.open(ctx)
	if err != nil {
		return result, fmt.Errorf("%w: verification reader unavailable", ErrUnknown)
	}
	defer verifyDB.Close()
	if err = s.configureBulkDB(ctx, verifyDB); err != nil {
		return result, fmt.Errorf("%w: verification resource profile unavailable", ErrUnknown)
	}
	verifySegment := "(SELECT " + bulkColumns + " FROM " + verifyTarget + " WHERE record_id IN (SELECT record_id FROM " + source + "))"
	equal, err := compareBulkSourceArgs(ctx, verifyDB, verifySegment, args, source, segment.Rows)
	if err != nil {
		return result, fmt.Errorf("%w: segment equality check failed: %v", ErrUnknown, err)
	}
	if !equal {
		return result, fmt.Errorf("%w: published bulk image did not verify", ErrUnknown)
	}
	var verifiedTotal int64
	if err = verifyDB.QueryRowContext(ctx, "SELECT count(*) FROM "+verifyTarget, args...).Scan(&verifiedTotal); err != nil || verifiedTotal != expectedBefore+segment.Rows {
		return result, fmt.Errorf("%w: published bulk row count did not verify", ErrUnknown)
	}
	return result, nil
}

type bulkSnapshotFile struct {
	Path string
	Rows int64
}

func bulkSnapshotFiles(ctx context.Context, db *sql.DB, snapshot TableSnapshot) ([]bulkSnapshotFile, int64, error) {
	if snapshot.SnapshotID == 0 {
		return nil, 0, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT file_path,record_count
FROM iceberg_metadata(?,snapshot_from_id:=?) WHERE status!='DELETED' AND content='EXISTING'`, snapshot.MetadataLocation, snapshot.SnapshotID)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var files []bulkSnapshotFile
	var total int64
	seen := map[string]bool{}
	for rows.Next() {
		var file bulkSnapshotFile
		if err = rows.Scan(&file.Path, &file.Rows); err != nil || file.Path == "" || file.Rows < 0 || seen[file.Path] {
			return nil, 0, errors.Join(ErrEvidence, err)
		}
		seen[file.Path] = true
		files = append(files, file)
		total += file.Rows
	}
	return files, total, rows.Err()
}

func bulkSnapshotDelta(before, after []bulkSnapshotFile) ([]bulkSnapshotFile, error) {
	prior := make(map[string]bulkSnapshotFile, len(before))
	for _, file := range before {
		prior[file.Path] = file
	}
	var added []bulkSnapshotFile
	for _, file := range after {
		if old, ok := prior[file.Path]; ok {
			if old != file {
				return nil, ErrEvidence
			}
			delete(prior, file.Path)
		} else {
			added = append(added, file)
		}
	}
	if len(prior) != 0 {
		return nil, ErrConflict
	}
	return added, nil
}

func bulkParentSnapshot(current TableSnapshot) (TableSnapshot, error) {
	if !current.parentKnown || current.SnapshotID <= 0 || current.parentSnapshotID < 0 || current.parentSnapshotID == current.SnapshotID {
		return TableSnapshot{}, ErrEvidence
	}
	if current.parentSnapshotID == 0 {
		return TableSnapshot{}, nil
	}
	parent := current
	parent.SnapshotID = current.parentSnapshotID
	parent.parentKnown, parent.parentSnapshotID = false, 0
	// An expired parent remains that exact ID: the subsequent native scan must
	// fail rather than silently treating unrelated retained history as its base.
	return parent, nil
}

func bulkParquetFiles(files []bulkSnapshotFile) string {
	paths := make([]string, len(files))
	for i, file := range files {
		paths[i] = bulkSQLLiteral(file.Path)
	}
	return "read_parquet([" + strings.Join(paths, ",") + "])"
}

func compareBulkRegisteredFiles(ctx context.Context, db *sql.DB, dir string, segments []BulkSegment, added []bulkSnapshotFile) (bool, error) {
	if len(segments) != len(added) {
		return false, nil
	}
	byDigest := make(map[string]bulkSnapshotFile, len(added))
	for _, file := range added {
		name := filepath.Base(file.Path)
		if filepath.Ext(name) != ".parquet" {
			return false, nil
		}
		digest := strings.TrimSuffix(name, ".parquet")
		if len(digest) != 64 || byDigest[digest].Path != "" {
			return false, nil
		}
		byDigest[digest] = file
	}
	for _, segment := range segments {
		file, ok := byDigest[segment.SHA256]
		if !ok || file.Rows != segment.Rows {
			return false, nil
		}
		target := bulkParquetFiles([]bulkSnapshotFile{file})
		source := bulkSegmentsSource(dir, []BulkSegment{segment})
		equal, err := compareBulkSource(ctx, db, target, source, segment.Rows)
		if err != nil || !equal {
			return equal, err
		}
	}
	return true, nil
}

// publishBulkSegmentsSnapshot verifies only the files added by the new snapshot.
// The collection fence guarantees this is an append-only initial image. Reading
// the full table to rediscover one commit group would make restart verification
// quadratic and eventually retain unrelated wide BLOB pages in the engine.
func (s *Store) publishBulkSegmentsSnapshot(ctx context.Context, dir string, collection jsonprofile.Collection, segments []BulkSegment, expectedBefore int64, table string) (bulkSegmentPublishResult, error) {
	var result bulkSegmentPublishResult
	expectedRows := bulkSegmentsRows(segments)
	physical, _ := tableName(collection)
	current, err := s.load(ctx, physical)
	if err != nil {
		return result, err
	}
	verifyDB, err := s.open(ctx)
	if err != nil {
		return result, err
	}
	defer verifyDB.Close()
	if err = s.configureBulkDB(ctx, verifyDB); err != nil {
		return result, err
	}
	currentFiles, total, err := bulkSnapshotFiles(ctx, verifyDB, current)
	if err != nil {
		return result, err
	}
	source := bulkSegmentsSource(dir, segments)
	var beforeFiles []bulkSnapshotFile
	currentTotal := total
	if total == expectedBefore {
		beforeFiles = currentFiles
		if s.bulkRegister != nil {
			files := make([]BulkRegistrationFile, len(segments))
			for i, segment := range segments {
				files[i] = BulkRegistrationFile{Source: filepath.Join(dir, segment.Path), Digest: segment.SHA256, Rows: segment.Rows, Bytes: segment.FileBytes}
			}
			if err = s.bulkRegister(ctx, physical, current, bulkRegistrationOperation(segments), files); err != nil {
				return result, err
			}
		} else {
			writer, openErr := s.open(ctx)
			if openErr != nil {
				return result, openErr
			}
			defer writer.Close()
			if err = s.configureBulkDB(ctx, writer); err != nil {
				return result, err
			}
			tx, beginErr := writer.BeginTx(ctx, nil)
			if beginErr != nil {
				return result, beginErr
			}
			changed, execErr := tx.ExecContext(ctx, "INSERT INTO "+table+" ("+bulkColumns+") SELECT "+bulkColumns+" FROM "+source)
			if execErr != nil {
				_ = tx.Rollback()
				return result, execErr
			}
			if rows, rowsErr := changed.RowsAffected(); rowsErr != nil || rows != expectedRows {
				_ = tx.Rollback()
				return result, fmt.Errorf("%w: bulk insert affected %d rows, expected %d (%v)", ErrEvidence, rows, expectedRows, rowsErr)
			}
			if err = tx.Commit(); err != nil {
				return result, fmt.Errorf("%w: %v", ErrUnknown, err)
			}
		}
		current, err = s.load(ctx, physical)
		if err != nil || current.SnapshotID == 0 {
			return result, fmt.Errorf("%w: published snapshot unavailable", ErrUnknown)
		}
		currentFiles, total, err = bulkSnapshotFiles(ctx, verifyDB, current)
		if err != nil {
			return result, fmt.Errorf("%w: published file inventory unavailable: %v", ErrUnknown, err)
		}
		currentTotal = total
	} else if total == expectedBefore+expectedRows {
		parent, parentErr := bulkParentSnapshot(current)
		if parentErr != nil {
			return result, parentErr
		}
		beforeFiles, total, err = bulkSnapshotFiles(ctx, verifyDB, parent)
		if err != nil || total != expectedBefore {
			return result, errors.Join(ErrConflict, err)
		}
		result.Reconciled = true
	} else {
		return result, ErrConflict
	}
	if currentTotal != expectedBefore+expectedRows {
		return result, fmt.Errorf("%w: published bulk row count did not verify", ErrUnknown)
	}
	added, err := bulkSnapshotDelta(beforeFiles, currentFiles)
	if err != nil || len(added) == 0 {
		return result, errors.Join(ErrUnknown, err)
	}
	var addedRows int64
	for _, file := range added {
		addedRows += file.Rows
	}
	if addedRows != expectedRows {
		return result, ErrEvidence
	}
	var equal bool
	if s.bulkRegister != nil {
		equal, err = compareBulkRegisteredFiles(ctx, verifyDB, dir, segments, added)
	} else {
		equal, err = compareBulkSource(ctx, verifyDB, bulkParquetFiles(added), source, expectedRows)
	}
	if err != nil {
		return result, fmt.Errorf("%w: segment equality check failed: %v", ErrUnknown, err)
	}
	if !equal {
		return result, fmt.Errorf("%w: published bulk image did not verify", ErrUnknown)
	}
	result.SnapshotID = current.SnapshotID
	result.DataFiles = len(added)
	result.verified = &current
	if s.bulkRegister != nil {
		result.headFiles = make(map[string]string, len(added))
		for _, file := range added {
			if !retentionPayloadPath(current.MetadataLocation, file.Path) {
				result.headFiles = nil
				break
			}
			digest := strings.TrimSuffix(filepath.Base(file.Path), ".parquet")
			result.headFiles[digest] = file.Path
		}
	}
	return result, nil
}

// compareBulkSourceArgs is the parameterized-snapshot form of compareBulkSource.
func compareBulkSourceArgs(ctx context.Context, db *sql.DB, target string, targetArgs []any, source string, expected int64) (bool, error) {
	var targetRows, sourceRows int64
	var targetDigest, sourceDigest string
	if err := db.QueryRowContext(ctx, bulkDigestQuery(target), targetArgs...).Scan(&targetRows, &targetDigest); err != nil || targetRows != expected {
		return false, err
	}
	if err := db.QueryRowContext(ctx, bulkDigestQuery(source)).Scan(&sourceRows, &sourceDigest); err != nil {
		return false, err
	}
	return sourceRows == expected && targetDigest == sourceDigest, nil
}

func (s *Store) bulkHeads(ctx context.Context, c jsonprofile.Collection, ids, files []string) (map[string]Record, error) {
	if len(ids) == 0 || len(ids) > MaxBatchRecords {
		return nil, ErrBatchLimit
	}
	table, err := s.table(c)
	if err != nil {
		return nil, err
	}
	done := publicationPhase(ctx, "bulk_heads.open", len(ids))
	db, err := s.open(ctx)
	done()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if len(files) > 0 {
		done = publicationPhase(ctx, "bulk_heads.file", len(ids))
		args := make([]any, len(files))
		for i, file := range files {
			args[i] = file
		}
		source := "read_parquet([" + strings.TrimSuffix(strings.Repeat("?,", len(files)), ",") + "])"
		heads, readErr := readManyFrom(ctx, db, source, args, c, ids)
		done()
		if readErr == nil {
			return heads, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The source objects remain subject to normal Iceberg reclamation.
		// A failed direct lookup never authorizes an absent ID.
	}
	done = publicationPhase(ctx, "bulk_heads.read", len(ids))
	defer done()
	return readMany(ctx, db, table, c, ids)
}
