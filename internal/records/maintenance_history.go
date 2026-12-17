package records

import (
	"context"
	"database/sql"
)

const maintenanceHistoryKeep = 128

// Caller holds the store gate. Only terminal, fully acknowledged jobs qualify;
// records, request/retry ledgers, and current archive publications are untouched.
func (s *Store) pruneMaintenanceHistory(ctx context.Context, keep int, hook func() error) error {
	if err := s.checkDiskSpace(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT job_id FROM maintenance_jobs j
WHERE state='complete' AND completed_at IS NOT NULL
AND EXISTS(SELECT 1 FROM maintenance_inputs WHERE job_id=j.job_id)
AND expired_rows>=0 AND expired_bytes>=0 AND kept_rows>=0
AND (kept_rows>0 OR (SELECT count(*) FROM maintenance_gc g WHERE g.job_id=j.job_id AND g.batch_id=j.job_id AND g.done AND g.suffix IN ('.manifest.json','.parquet','.jsonl.zst'))=3)
AND job_id NOT IN (SELECT job_id FROM maintenance_jobs WHERE state='complete' ORDER BY CAST(completed_at AS TIMESTAMPTZ) DESC,job_id DESC LIMIT ?)
AND NOT EXISTS(SELECT 1 FROM maintenance_rows WHERE job_id=j.job_id)
AND NOT EXISTS(SELECT 1 FROM maintenance_gc WHERE job_id=j.job_id AND (done IS NOT TRUE OR suffix NOT IN ('.manifest.json','.parquet','.jsonl.zst') OR suffix IS NULL))
AND NOT EXISTS(SELECT 1 FROM maintenance_inputs i WHERE i.job_id=j.job_id AND
 (SELECT count(*) FROM maintenance_gc g WHERE g.job_id=j.job_id AND g.batch_id=i.batch_id AND g.done AND g.suffix IN ('.manifest.json','.parquet','.jsonl.zst'))!=3)
AND NOT EXISTS(SELECT 1 FROM maintenance_gc g WHERE g.job_id=j.job_id AND
 (EXISTS(SELECT 1 FROM revisions WHERE flush_batch=g.batch_id)
 OR EXISTS(SELECT 1 FROM flush_batches WHERE batch_id=g.batch_id AND state IS DISTINCT FROM 'retired')
 OR EXISTS(SELECT 1 FROM maintenance_inputs i JOIN maintenance_jobs other ON other.job_id=i.job_id WHERE i.batch_id=g.batch_id AND other.state IS DISTINCT FROM 'complete')))
ORDER BY CAST(completed_at AS TIMESTAMPTZ),job_id LIMIT 16`, keep)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err = foldMaintenanceJob(ctx, tx, id); err != nil {
			return err
		}
	}
	if hook != nil {
		if err = hook(); err != nil {
			return err
		}
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return err
	}
	return tx.Commit()
}

func foldMaintenanceJob(ctx context.Context, tx *sql.Tx, id string) error {
	_, err := tx.ExecContext(ctx, `UPDATE maintenance_status SET
 folded_completed=folded_completed+1,
 folded_expired_rows=folded_expired_rows+(SELECT expired_rows FROM maintenance_jobs WHERE job_id=?),
 folded_expired_bytes=folded_expired_bytes+(SELECT expired_bytes FROM maintenance_jobs WHERE job_id=?),
 folded_deleted_objects=folded_deleted_objects+(SELECT count(*) FROM maintenance_gc WHERE job_id=? AND done)
 WHERE id=1`, id, id, id)
	if err != nil {
		return err
	}
	// Retired input publications have no live revisions or active job references.
	// Remove stale derived synopses, not query-workload learning or live indexes.
	retired := `SELECT b.batch_id FROM flush_batches b JOIN maintenance_inputs i ON i.batch_id=b.batch_id
 WHERE i.job_id=? AND b.state='retired'
 AND NOT EXISTS(SELECT 1 FROM revisions r WHERE r.flush_batch=b.batch_id)
 AND NOT EXISTS(SELECT 1 FROM maintenance_inputs other WHERE other.batch_id=b.batch_id AND other.job_id!=?)
 AND NOT EXISTS(SELECT 1 FROM maintenance_gc other WHERE other.batch_id=b.batch_id AND other.job_id!=?)`
	for _, table := range []string{"file_synopses", "archive_sizes"} {
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE batch_id IN ("+retired+")", id, id, id); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM flush_batches WHERE batch_id IN ("+retired+")", id, id, id); err != nil {
		return err
	}
	for _, table := range []string{"maintenance_gc", "maintenance_inputs", "maintenance_jobs"} {
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE job_id=?", id); err != nil {
			return err
		}
	}
	return nil
}
