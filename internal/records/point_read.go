package records

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

// One archive pass, charged using retained revision bytes including history.
// This is conservative logical input accounting, not a physical I/O guarantee.
const maxPointArchiveBytes int64 = 256 * 1024 * 1024

// Caller holds the foreground gate from pointer resolution through verification,
// preventing writes/compaction from changing or retiring this revision's file.
func (s *Store) readPointPayloadLocked(ctx context.Context, r Record, metadata string) (string, error) {
	var snapshot int64
	var batch, state, destination sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT r.snapshot,r.flush_batch,b.state,b.destination
FROM revisions r LEFT JOIN flush_batches b ON b.batch_id=r.flush_batch
WHERE r.tenant_id=? AND r.record_id=? AND r.revision=?`, r.TenantID, r.RecordID, r.Revision).Scan(&snapshot, &batch, &state, &destination)
	if errors.Is(err, sql.ErrNoRows) || err == nil && batch.Valid && (!state.Valid || state.String != "published" && state.String != "staged") {
		return "", problem("archive_mismatch", "current revision has an invalid archive pointer")
	}
	if err != nil {
		return "", err
	}
	if !batch.Valid || state.String == "staged" {
		var data sql.NullString
		err = s.db.QueryRowContext(ctx, "SELECT data FROM heads WHERE tenant_id=? AND record_id=? AND revision=?", r.TenantID, r.RecordID, r.Revision).Scan(&data)
		if err == nil && !data.Valid {
			return "", problem("archive_mismatch", "unpublished current payload is not resident")
		}
		return data.String, err
	}
	path := destination.String + ".parquet"
	root := strings.TrimSuffix(destination.String, "/"+batch.String)
	if !destination.Valid || strings.ContainsAny(path, "*?[]") || ownedDestination(root, destination.String, batch.String) != nil {
		return "", problem("archive_mismatch", "catalog contains a nonliteral or unowned archive path")
	}
	size, err := s.archiveBytesLocked(ctx, []string{batch.String})
	if err != nil {
		return "", err
	}
	if size > maxPointArchiveBytes {
		return "", problem("budget_exceeded", "point read archive exceeds 256 MiB logical input; use smaller flush or compaction batches")
	}
	// Never materialize an unbounded number of duplicates, nor an oversized
	// payload, into Go. Verify the returned bytes in this same single read.
	rows, err := s.db.QueryContext(ctx, `SELECT payload_hash,deleted,snapshot,
 CASE WHEN octet_length(encode(CAST(data AS VARCHAR)))<=? THEN CAST(data AS VARCHAR) ELSE NULL END,
 CAST(metadata AS VARCHAR)=?
FROM read_parquet(?,hive_partitioning=false)
WHERE tenant_id=? AND record_id=? AND revision=? LIMIT 2`, MaxRecordBytes, metadata, path, r.TenantID, r.RecordID, r.Revision)
	if err != nil {
		return "", pointArchiveError(ctx)
	}
	defer rows.Close()
	var data string
	var count int
	valid := true
	for rows.Next() {
		var hash sql.NullString
		var deleted, sameMetadata sql.NullBool
		var revisionSnapshot sql.NullInt64
		var payload sql.NullString
		if err = rows.Scan(&hash, &deleted, &revisionSnapshot, &payload, &sameMetadata); err != nil {
			return "", pointArchiveError(ctx)
		}
		count++
		valid = valid && hash.Valid && hash.String == r.PayloadHash && deleted.Valid && !deleted.Bool &&
			revisionSnapshot.Valid && revisionSnapshot.Int64 == snapshot && payload.Valid &&
			Hash([]byte(payload.String)) == r.PayloadHash && sameMetadata.Valid && sameMetadata.Bool
		data = payload.String
	}
	if rows.Err() != nil {
		return "", pointArchiveError(ctx)
	}
	if count != 1 || !valid {
		return "", problem("archive_mismatch", "archive current row is missing, duplicated, or differs from committed record")
	}
	return data, nil
}

func pointArchiveError(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return problem("archive_unavailable", "cannot read required archive file; no local-head fallback was used")
}
