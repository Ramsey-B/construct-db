package records

import (
	"context"
	"database/sql"
	"errors"
)

// SQL NULL is the durable nonresident marker. The JSON value null is the
// non-NULL string "null", so no payload value is reserved as a sentinel.
func (s *Store) initPayloadResidency(ctx context.Context) error {
	var nullable string
	if err := s.db.QueryRowContext(ctx, "SELECT is_nullable FROM information_schema.columns WHERE table_catalog=current_database() AND table_schema='main' AND table_name='heads' AND column_name='data'").Scan(&nullable); err != nil {
		return err
	}
	// Avoid redundant ALTER after migration: it can conflict with dependent
	// indexes even though there is no constraint left to remove.
	if nullable == "NO" {
		if _, err := s.db.ExecContext(ctx, "ALTER TABLE heads ALTER COLUMN data DROP NOT NULL"); err != nil {
			return err
		}
	}
	var invalid bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(
 SELECT 1 FROM revisions r LEFT JOIN flush_batches b ON b.batch_id=r.flush_batch
 WHERE r.data IS NULL AND (b.state IS NULL OR b.state!='published')
 UNION ALL
 SELECT 1 FROM heads h LEFT JOIN revisions r ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id AND h.revision=r.revision
 LEFT JOIN flush_batches b ON b.batch_id=r.flush_batch
 WHERE h.data IS NULL AND (b.state IS NULL OR b.state!='published'))`).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return problem("archive_mismatch", "nonresident payload has no published archive pointer")
	}
	if s.queryReadMode != "parquet" {
		return s.requireResidentHeads(ctx)
	}
	return nil
}

func (s *Store) requireResidentHeads(ctx context.Context) error {
	var cold bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM heads WHERE NOT deleted AND data IS NULL)").Scan(&cold); err != nil {
		return err
	}
	if cold {
		return problem("archive_mismatch", "current payloads are nonresident; use QUERY_READ_MODE=parquet")
	}
	return nil
}

type PayloadResidencyStatus struct {
	ResidentHeads         int64  `json:"resident_heads"`
	ArchivedHeads         int64  `json:"archived_heads"`
	ResidentRevisions     int64  `json:"resident_revisions"`
	ArchivedRevisions     int64  `json:"archived_revisions"`
	ResidentRevisionBytes int64  `json:"resident_revision_bytes"`
	ArchivedRevisionBytes int64  `json:"archived_revision_bytes"`
	LastError             string `json:"last_error,omitempty"`
}

func (s *Store) payloadResidencyStatus(ctx context.Context) (PayloadResidencyStatus, error) {
	out := PayloadResidencyStatus{LastError: s.evictionError}
	err := s.db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM heads WHERE data IS NOT NULL),
 (SELECT count(*) FROM heads WHERE data IS NULL),
 count(*) FILTER(WHERE data IS NOT NULL),count(*) FILTER(WHERE data IS NULL),
 coalesce(sum(payload_bytes) FILTER(WHERE data IS NOT NULL),0),
 coalesce(sum(payload_bytes) FILTER(WHERE data IS NULL),0) FROM revisions`).Scan(
		&out.ResidentHeads, &out.ArchivedHeads, &out.ResidentRevisions, &out.ArchivedRevisions,
		&out.ResidentRevisionBytes, &out.ArchivedRevisionBytes)
	return out, err
}

// EvictPublished removes only redundant local payload copies, never archives or
// record metadata. Each pass verifies one whole published batch before one
// atomic transaction clears revision copies and matching current head copies.
// Pending/staged revisions and tombstones remain resident. Retry needs no job
// log: either the NULL markers committed together, or the copies remain intact.
func (s *Store) EvictPublished(ctx context.Context) (err error) {
	workCtx, err := s.mu.Background(ctx, "eviction", false)
	if err != nil {
		return err
	}
	ctx = workCtx
	defer s.mu.Unlock()
	defer func() {
		if err != nil {
			// Fixed diagnostic only; do not expose native errors/paths/credentials.
			s.evictionError = "payload eviction deferred; local copies were retained"
		}
	}()
	if s.queryReadMode != "parquet" {
		return problem("invalid_request", "payload eviction requires parquet read mode")
	}
	var id, destination string
	// Rotate after failed/oversized candidates too. Cursor is only scheduling;
	// correctness and retry eligibility come from durable residency, not memory.
	err = s.db.QueryRowContext(ctx, `SELECT b.batch_id,b.destination FROM flush_batches b
 WHERE b.state='published' AND (
 EXISTS(SELECT 1 FROM revisions r WHERE r.flush_batch=b.batch_id AND NOT r.deleted AND r.data IS NOT NULL)
 OR EXISTS(SELECT 1 FROM revisions r JOIN heads h ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id AND h.revision=r.revision
 WHERE r.flush_batch=b.batch_id AND NOT h.deleted AND h.data IS NOT NULL))
 ORDER BY CASE WHEN b.batch_id>? THEN 0 ELSE 1 END,b.batch_id LIMIT 1`, s.evictionCursor).Scan(&id, &destination)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	s.evictionCursor = id
	defer s.clearWorkerArchives()
	if err = s.stageWorkerArchives(ctx, []string{id}); err != nil {
		return err
	}
	// Also require the lossless recovery format to match the verified private
	// copy. Both published formats must be intact before relinquishing copies.
	if err = s.verifyCompactionFrom(ctx, "worker_archive_rows", "true", destination); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return problem("archive_mismatch", "cannot verify both published archive formats for eviction")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var invalid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM heads h JOIN revisions r
 ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id AND h.revision=r.revision
 WHERE r.flush_batch=? AND (h.payload_hash IS DISTINCT FROM r.payload_hash OR h.metadata IS DISTINCT FROM r.metadata OR h.deleted IS DISTINCT FROM r.deleted))`, id).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return problem("archive_mismatch", "current head differs from archived revision metadata")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE heads SET data=NULL WHERE NOT deleted AND data IS NOT NULL AND
 (tenant_id,record_id,revision) IN (SELECT tenant_id,record_id,revision FROM revisions WHERE flush_batch=?)`, id); err != nil {
		return err
	}
	if err = releasePayloadBudget(ctx, tx, "flush_batch=? AND NOT deleted AND data IS NOT NULL", id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE revisions SET data=NULL,resident_payload_bytes=0 WHERE flush_batch=? AND NOT deleted AND data IS NOT NULL", id); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	s.evictionError = ""
	return nil
}
