package records

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
)

// Logical canonical JSON bytes, not compressed object sizes. NULL revision sizes
// are migration markers, never zero-byte estimates; initialized before eviction.
func (s *Store) initArchiveSizes(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `ALTER TABLE revisions ADD COLUMN IF NOT EXISTS payload_bytes BIGINT;
ALTER TABLE revisions ADD COLUMN IF NOT EXISTS metadata_bytes BIGINT;
CREATE TABLE IF NOT EXISTS archive_sizes(
 batch_id VARCHAR PRIMARY KEY,tenant_id VARCHAR,destination VARCHAR,row_count BIGINT,
 payload_bytes BIGINT,metadata_bytes BIGINT);`); err != nil {
		return err
	}
	var missing bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM revisions WHERE
 (payload_bytes IS NULL OR metadata_bytes IS NULL) AND (data IS NULL OR metadata IS NULL))`).Scan(&missing); err != nil {
		return err
	}
	if missing {
		return fmt.Errorf("archive size migration requires retained local payloads")
	}
	// Each atomic update marks its page complete. Restart never adds twice.
	for {
		result, err := s.db.ExecContext(ctx, `UPDATE revisions SET
 payload_bytes=octet_length(encode(data)),metadata_bytes=octet_length(encode(metadata))
WHERE (tenant_id,record_id,revision) IN (
 SELECT tenant_id,record_id,revision FROM revisions WHERE payload_bytes IS NULL OR metadata_bytes IS NULL
 ORDER BY tenant_id,record_id,revision LIMIT 32)`)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil || n == 0 {
			if err != nil {
				return err
			}
			break
		}
	}
	// Published/staged batches still own all their revision rows. Retired batches
	// do not: never reconstruct them from the now-moved pointers.
	for {
		var id string
		err := s.db.QueryRowContext(ctx, `SELECT b.batch_id FROM flush_batches b LEFT JOIN archive_sizes a USING(batch_id)
WHERE b.state IN ('published','staged') AND a.batch_id IS NULL ORDER BY b.batch_id LIMIT 1`).Scan(&id)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if err = saveArchiveSize(ctx, tx, id); err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
	}
}

func archiveLogicalBytes(rows, payload, metadata int64) (int64, error) {
	if rows <= 0 || rows > math.MaxInt64/4096 || payload < rows || metadata < 2*rows {
		return 0, problem("archive_mismatch", "invalid archive size metadata")
	}
	total, err := addQueryCost(rows*4096, payload)
	if err == nil {
		total, err = addQueryCost(total, metadata)
	}
	if err != nil {
		return 0, problem("archive_mismatch", "archive size metadata overflows")
	}
	return total, nil
}

// Commit alongside flush staging or compaction pointer publication. Repeated
// staging/recovery replaces the same immutable contribution, never adds to it.
func saveArchiveSize(ctx context.Context, tx *sql.Tx, id string) error {
	var tenant, destination string
	var expected, count, payload, metadata, invalid int64
	if err := tx.QueryRowContext(ctx, "SELECT tenant_id,destination,row_count FROM flush_batches WHERE batch_id=?", id).Scan(&tenant, &destination, &expected); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT count(*),COALESCE(sum(payload_bytes),0),COALESCE(sum(metadata_bytes),0),
 count(*) FILTER(WHERE tenant_id!=? OR payload_bytes IS NULL OR metadata_bytes IS NULL OR payload_bytes<1 OR metadata_bytes<2)
FROM revisions WHERE flush_batch=?`, tenant, id).Scan(&count, &payload, &metadata, &invalid); err != nil {
		return err
	}
	if count != expected || invalid != 0 {
		return problem("archive_mismatch", "archive size source differs from committed batch")
	}
	if _, err := archiveLogicalBytes(count, payload, metadata); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO archive_sizes VALUES (?,?,?,?,?,?) ON CONFLICT(batch_id) DO UPDATE SET
 tenant_id=excluded.tenant_id,destination=excluded.destination,row_count=excluded.row_count,
 payload_bytes=excluded.payload_bytes,metadata_bytes=excluded.metadata_bytes`, id, tenant, destination, count, payload, metadata)
	return err
}

// Read at most the already-bounded query file set. Missing/stale size metadata
// fails closed; request-time scans of raw revisions are never a fallback.
func (s *Store) archiveBytesLocked(ctx context.Context, ids []string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	if len(ids) > maxQueryArchiveFiles {
		return 0, problem("budget_exceeded", "archive size lookup exceeds file limit")
	}
	params, args := make([]string, len(ids)), make([]any, len(ids))
	for i, id := range ids {
		params[i], args[i] = "?", id
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.row_count,a.payload_bytes,a.metadata_bytes FROM archive_sizes a
JOIN flush_batches b ON b.batch_id=a.batch_id AND b.tenant_id=a.tenant_id AND b.destination=a.destination AND b.row_count=a.row_count
WHERE b.state='published' AND a.batch_id IN (`+strings.Join(params, ",")+`)`, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var total int64
	var matched int
	for rows.Next() {
		var count, payload, metadata int64
		if err = rows.Scan(&count, &payload, &metadata); err != nil {
			return 0, problem("archive_mismatch", "invalid archive size metadata")
		}
		size, err := archiveLogicalBytes(count, payload, metadata)
		if err != nil {
			return 0, err
		}
		if total, err = addQueryCost(total, size); err != nil {
			return 0, problem("archive_mismatch", "archive size total overflows")
		}
		matched++
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	if matched != len(ids) {
		return 0, problem("archive_mismatch", "required archive size metadata is missing or stale")
	}
	return total, nil
}
