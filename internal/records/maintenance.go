package records

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type MaintenanceConfig struct {
	Destination      string
	HistoryRetention time.Duration
	MinBatches       int
	MaxBatches       int
	MaxRows          int64
	MaxBytes         int64
}

type MaintenanceStatus struct {
	PendingJobs         int64   `json:"pending_jobs"`
	CompletedJobs       int64   `json:"completed_jobs"`
	ExpiredRevisions    int64   `json:"expired_revisions"`
	ExpiredPayloadBytes int64   `json:"expired_payload_bytes"`
	DeletedObjects      int64   `json:"deleted_objects"`
	LastAttempt         *string `json:"last_attempt"`
	LastSuccess         *string `json:"last_success"`
	LastError           *string `json:"last_error"`
	OversizedBatches    int64   `json:"oversized_batches"`
}

type maintenanceJob struct {
	ID, Tenant, Destination, State string
	Retention                      int64
	Rows, Expired, ExpiredBytes    int64
}

func initMaintenance(db *sql.DB) error {
	_, err := db.Exec(`
ALTER TABLE revisions ADD COLUMN IF NOT EXISTS superseded_at VARCHAR;
UPDATE revisions AS old SET superseded_at=newer.ingested_at FROM revisions newer
WHERE old.tenant_id=newer.tenant_id AND old.record_id=newer.record_id
AND newer.revision=old.revision+1 AND old.superseded_at IS NULL;
CREATE TABLE IF NOT EXISTS maintenance_jobs (
 job_id VARCHAR PRIMARY KEY, tenant_id VARCHAR, destination VARCHAR, state VARCHAR,
 retention_ns BIGINT, kept_rows BIGINT, expired_rows BIGINT, expired_bytes BIGINT,
 created_at VARCHAR, completed_at VARCHAR);
CREATE TABLE IF NOT EXISTS maintenance_inputs (job_id VARCHAR, batch_id VARCHAR, PRIMARY KEY(job_id,batch_id));
CREATE TABLE IF NOT EXISTS maintenance_rows (job_id VARCHAR, tenant_id VARCHAR, record_id VARCHAR, revision BIGINT, keep BOOLEAN,
 PRIMARY KEY(job_id,tenant_id,record_id,revision));
CREATE TABLE IF NOT EXISTS maintenance_gc (job_id VARCHAR, batch_id VARCHAR, destination VARCHAR, suffix VARCHAR, done BOOLEAN,
 PRIMARY KEY(job_id,batch_id,suffix));
CREATE TABLE IF NOT EXISTS maintenance_status (id INTEGER PRIMARY KEY, last_attempt VARCHAR, last_success VARCHAR, last_error VARCHAR);
INSERT INTO maintenance_status (id,last_attempt,last_success,last_error) VALUES (1,NULL,NULL,NULL) ON CONFLICT DO NOTHING;
ALTER TABLE maintenance_status ADD COLUMN IF NOT EXISTS oversized_batches BIGINT DEFAULT 0;
ALTER TABLE maintenance_status ADD COLUMN IF NOT EXISTS folded_completed BIGINT DEFAULT 0;
ALTER TABLE maintenance_status ADD COLUMN IF NOT EXISTS folded_expired_rows BIGINT DEFAULT 0;
ALTER TABLE maintenance_status ADD COLUMN IF NOT EXISTS folded_expired_bytes BIGINT DEFAULT 0;
ALTER TABLE maintenance_status ADD COLUMN IF NOT EXISTS folded_deleted_objects BIGINT DEFAULT 0;
`)
	return err
}

func (s *Store) maintenanceStatus(ctx context.Context) (MaintenanceStatus, error) {
	var out MaintenanceStatus
	err := s.db.QueryRowContext(ctx, `SELECT
(SELECT count(*) FROM maintenance_jobs WHERE state!='complete'),
folded_completed+(SELECT count(*) FROM maintenance_jobs WHERE state='complete'),
folded_expired_rows+(SELECT COALESCE(sum(expired_rows),0) FROM maintenance_jobs WHERE state!='staged'),
folded_expired_bytes+(SELECT COALESCE(sum(expired_bytes),0) FROM maintenance_jobs WHERE state!='staged'),
folded_deleted_objects+(SELECT count(*) FROM maintenance_gc WHERE done),last_attempt,last_success,last_error,oversized_batches FROM maintenance_status WHERE id=1`).Scan(
		&out.PendingJobs, &out.CompletedJobs, &out.ExpiredRevisions, &out.ExpiredPayloadBytes, &out.DeletedObjects, &out.LastAttempt, &out.LastSuccess, &out.LastError, &out.OversizedBatches)
	return out, err
}

// Maintain is one bounded automatic maintenance pass. The catalog is the commit
// point: staged output is never authoritative; retired files are never inputs.
func (s *Store) Maintain(ctx context.Context, cfg MaintenanceConfig) (err error) {
	if err = cfg.Validate(); err != nil {
		return err
	}
	workCtx, err := s.mu.Background(ctx, "maintenance", false)
	if err != nil {
		return err
	}
	ctx = workCtx
	defer s.mu.Unlock()
	// Optional bookkeeping pruning must not prevent archive recovery under pressure.
	if s.checkDiskSpace(ctx) == nil {
		if err = s.pruneMaintenanceHistory(ctx, maintenanceHistoryKeep, nil); err != nil {
			return err
		}
	}
	now := time.Now().UTC()
	defer func() {
		statusCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var message any
		if err != nil {
			message = err.Error()
		}
		_, _ = s.db.ExecContext(statusCtx, "UPDATE maintenance_status SET last_attempt=?,last_error=?,last_success=CASE WHEN ? THEN ? ELSE last_success END WHERE id=1", now.Format(time.RFC3339Nano), message, err == nil, time.Now().UTC().Format(time.RFC3339Nano))
	}()
	j, err := s.loadMaintenanceJob(ctx)
	if err != nil {
		return err
	}
	if j == nil {
		j, err = s.stageMaintenance(ctx, cfg, now)
		if err != nil || j == nil {
			return err
		}
	}
	if j.Retention != int64(cfg.HistoryRetention) {
		return fmt.Errorf("pending maintenance job uses a different retention policy; restore its policy to finish safely")
	}
	if err = ownedDestination(cfg.Destination, j.Destination, j.ID); err != nil {
		return err
	}
	if j.State == "staged" {
		if err = s.publishMaintenance(ctx, *j); err != nil {
			return err
		}
	}
	return s.cleanupMaintenance(ctx, cfg, *j)
}

func (cfg MaintenanceConfig) Validate() error {
	if cfg.HistoryRetention < 0 || cfg.MinBatches < 2 || cfg.MaxBatches < cfg.MinBatches || cfg.MaxBatches > 32 || cfg.MaxRows < 1 || cfg.MaxBytes < 1 {
		return fmt.Errorf("invalid maintenance limits")
	}
	return ownedDestination(cfg.Destination, strings.TrimRight(cfg.Destination, "/")+"/"+strings.Repeat("0", 32), strings.Repeat("0", 32))
}

func (s *Store) loadMaintenanceJob(ctx context.Context) (*maintenanceJob, error) {
	var j maintenanceJob
	err := s.db.QueryRowContext(ctx, "SELECT job_id,tenant_id,destination,state,retention_ns,kept_rows,expired_rows,expired_bytes FROM maintenance_jobs WHERE state!='complete' ORDER BY created_at,job_id LIMIT 1").Scan(&j.ID, &j.Tenant, &j.Destination, &j.State, &j.Retention, &j.Rows, &j.Expired, &j.ExpiredBytes)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return &j, err
}

func (s *Store) stageMaintenance(ctx context.Context, cfg MaintenanceConfig, now time.Time) (*maintenanceJob, error) {
	// Never create a new durable job that the archive staging limit cannot run.
	if cfg.MaxBytes > maxWorkerArchiveBytes {
		cfg.MaxBytes = maxWorkerArchiveBytes
	}
	cutoff := now.Add(-cfg.HistoryRetention).Format(time.RFC3339Nano)
	_, err := s.db.ExecContext(ctx, `UPDATE maintenance_status SET oversized_batches=(
 SELECT count(*) FROM (SELECT count(*) AS rows,sum(r.payload_bytes+r.metadata_bytes+4096) AS bytes
 FROM revisions r JOIN flush_batches b ON b.batch_id=r.flush_batch
 WHERE b.state='published' AND b.destination=? || '/' || b.batch_id GROUP BY b.batch_id) sized WHERE rows>? OR bytes>?) WHERE id=1`, strings.TrimRight(cfg.Destination, "/"), cfg.MaxRows, cfg.MaxBytes)
	if err != nil {
		return nil, err
	}
	// Pick a bounded bundle for one tenant. Prefer expiring batches and pack
	// small files first. Full/oversized files are not endlessly rewritten.
	rows, err := s.db.QueryContext(ctx, `WITH sizes AS (
 SELECT b.batch_id,b.tenant_id,b.destination,b.created_at,count(*) AS rows,
 sum(r.payload_bytes+r.metadata_bytes+4096) AS bytes,
 count(*) FILTER(WHERE r.revision<h.revision AND CAST(r.superseded_at AS TIMESTAMPTZ)<=CAST(? AS TIMESTAMPTZ)) AS expired
 FROM flush_batches b JOIN revisions r ON r.flush_batch=b.batch_id
 JOIN heads h ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id
 WHERE b.state='published' AND b.destination=? || '/' || b.batch_id
 GROUP BY b.batch_id,b.tenant_id,b.destination,b.created_at
), ranked AS (
 SELECT *,row_number() OVER w AS rn,sum(bytes) OVER w AS total_bytes,sum(rows) OVER w AS total_rows
 FROM sizes WHERE bytes<=? AND rows<=?
 WINDOW w AS (PARTITION BY tenant_id ORDER BY (expired>0) DESC,bytes,batch_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
), available AS (
 SELECT * FROM ranked WHERE rn<=? AND total_bytes<=? AND total_rows<=?
), tenant AS (
 SELECT tenant_id FROM available GROUP BY tenant_id HAVING count(*)>=? OR sum(expired)>0 ORDER BY min(created_at),tenant_id LIMIT 1
)
SELECT batch_id,available.tenant_id,destination FROM available JOIN tenant USING(tenant_id) ORDER BY rn`, cutoff, strings.TrimRight(cfg.Destination, "/"), cfg.MaxBytes, cfg.MaxRows, cfg.MaxBatches, cfg.MaxBytes, cfg.MaxRows, cfg.MinBatches)
	if err != nil {
		return nil, err
	}
	type source struct{ id, tenant, dest string }
	var sources []source
	for rows.Next() {
		var v source
		if err = rows.Scan(&v.id, &v.tenant, &v.dest); err != nil {
			rows.Close()
			return nil, err
		}
		sources = append(sources, v)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(sources) == 0 {
		return nil, err
	}
	for _, v := range sources {
		if err = ownedDestination(cfg.Destination, v.dest, v.id); err != nil {
			return nil, err
		}
	}
	j := &maintenanceJob{ID: fmt.Sprintf("%x", randBytes()), Tenant: sources[0].tenant, State: "staged", Retention: int64(cfg.HistoryRetention)}
	j.Destination = strings.TrimRight(cfg.Destination, "/") + "/" + j.ID
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, v := range sources {
		if _, err = tx.ExecContext(ctx, "INSERT INTO maintenance_inputs VALUES (?,?)", j.ID, v.id); err != nil {
			return nil, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO maintenance_rows SELECT ?,r.tenant_id,r.record_id,r.revision,
 NOT COALESCE(r.revision<h.revision AND CAST(r.superseded_at AS TIMESTAMPTZ)<=CAST(? AS TIMESTAMPTZ),FALSE)
 FROM revisions r JOIN heads h ON h.tenant_id=r.tenant_id AND h.record_id=r.record_id
 WHERE r.flush_batch IN (SELECT batch_id FROM maintenance_inputs WHERE job_id=?)`, j.ID, cutoff, j.ID)
	if err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE m.keep),count(*) FILTER(WHERE NOT m.keep),
 COALESCE(sum(r.payload_bytes+r.metadata_bytes) FILTER(WHERE NOT m.keep),0)
 FROM maintenance_rows m JOIN revisions r USING(tenant_id,record_id,revision) WHERE job_id=?`, j.ID).Scan(&j.Rows, &j.Expired, &j.ExpiredBytes)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO maintenance_jobs VALUES (?,?,?,?,?,?,?,?,?,NULL)", j.ID, j.Tenant, j.Destination, j.State, j.Retention, j.Rows, j.Expired, j.ExpiredBytes, now.Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	return j, tx.Commit()
}

func (s *Store) publishMaintenance(ctx context.Context, j maintenanceJob) error {
	var sources []string
	rows, err := s.db.QueryContext(ctx, "SELECT batch_id FROM maintenance_inputs WHERE job_id=? ORDER BY batch_id", j.ID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		sources = append(sources, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	where := `(tenant_id,record_id,revision) IN (SELECT tenant_id,record_id,revision FROM maintenance_rows WHERE job_id=` + literal(j.ID) + ` AND keep)`
	defer s.clearWorkerArchives()
	if err = s.stageWorkerArchives(ctx, sources); err != nil {
		return err
	}
	if err = s.exportBatch(ctx, j.ID, j.Tenant, j.Destination, where, j.Rows, sources); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var unsafe int64
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM maintenance_rows m JOIN heads h ON h.tenant_id=m.tenant_id AND h.record_id=m.record_id AND h.revision=m.revision WHERE m.job_id=? AND NOT m.keep`, j.ID).Scan(&unsafe)
	if err != nil {
		return err
	}
	if unsafe != 0 {
		return fmt.Errorf("maintenance would remove current revisions")
	}
	// Replacement publication, local expiry, and the exact GC ledger commit together.
	if j.Rows > 0 {
		_, err = tx.ExecContext(ctx, "INSERT INTO flush_batches VALUES (?,?,?,?,'published',?,?)", j.ID, j.Tenant, j.Rows, j.Destination, time.Now().UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE revisions SET flush_batch=? WHERE (tenant_id,record_id,revision) IN (SELECT tenant_id,record_id,revision FROM maintenance_rows WHERE job_id=? AND keep)`, j.ID, j.ID)
	if err != nil {
		return err
	}
	if j.Rows > 0 {
		if err = saveArchiveSize(ctx, tx, j.ID); err != nil {
			return err
		}
	}
	if err = releasePayloadBudget(ctx, tx, `(tenant_id,record_id,revision) IN (SELECT tenant_id,record_id,revision FROM maintenance_rows WHERE job_id=? AND NOT keep)`, j.ID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM revisions WHERE (tenant_id,record_id,revision) IN (SELECT tenant_id,record_id,revision FROM maintenance_rows WHERE job_id=? AND NOT keep)`, j.ID)
	if err != nil {
		return err
	}
	for _, suffix := range []string{".manifest.json", ".parquet", ".jsonl.zst"} {
		_, err = tx.ExecContext(ctx, `INSERT INTO maintenance_gc SELECT ?,b.batch_id,b.destination,?,FALSE FROM flush_batches b JOIN maintenance_inputs i USING(batch_id) WHERE i.job_id=?`, j.ID, suffix, j.ID)
		if err != nil {
			return err
		}
		if j.Rows == 0 {
			if _, err = tx.ExecContext(ctx, "INSERT INTO maintenance_gc VALUES (?,?,?,?,FALSE)", j.ID, j.ID, j.Destination, suffix); err != nil {
				return err
			}
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE flush_batches SET state='retired' WHERE batch_id IN (SELECT batch_id FROM maintenance_inputs WHERE job_id=?)", j.ID)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM archive_sizes WHERE batch_id IN (SELECT batch_id FROM maintenance_inputs WHERE job_id=?)", j.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE maintenance_jobs SET state='cleanup' WHERE job_id=?", j.ID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) cleanupMaintenance(ctx context.Context, cfg MaintenanceConfig, j maintenanceJob) error {
	rows, err := s.db.QueryContext(ctx, "SELECT batch_id,destination,suffix FROM maintenance_gc WHERE job_id=? AND NOT done ORDER BY batch_id,suffix LIMIT 32", j.ID)
	if err != nil {
		return err
	}
	type target struct{ id, dest, suffix string }
	var targets []target
	for rows.Next() {
		var v target
		if err = rows.Scan(&v.id, &v.dest, &v.suffix); err != nil {
			rows.Close()
			return err
		}
		targets = append(targets, v)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	// Resolve every target before deleting anything. Never list/glob a bucket.
	for _, v := range targets {
		if err = ownedDestination(cfg.Destination, v.dest, v.id); err != nil {
			return err
		}
		if v.suffix != ".manifest.json" && v.suffix != ".parquet" && v.suffix != ".jsonl.zst" {
			return fmt.Errorf("invalid maintenance object suffix")
		}
		var active int64
		err = s.db.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM flush_batches WHERE destination=? AND state!='retired')+(SELECT count(*) FROM revisions WHERE flush_batch=?)", v.dest, v.id).Scan(&active)
		if err != nil {
			return err
		}
		if active > 0 {
			return fmt.Errorf("refusing to delete a referenced batch")
		}
	}
	if len(targets) > 0 && strings.HasPrefix(cfg.Destination, "s3://") {
		if s.objectClient == nil {
			return fmt.Errorf("S3 cleanup requires configured credentials")
		}
		if err = s.objectClient.checkUnversioned(ctx, cfg.Destination); err != nil {
			return err
		}
	}
	for _, v := range targets {
		if err = s.deleteOwnedObject(ctx, v.dest+v.suffix); err != nil {
			return err
		}
		if _, err = s.db.ExecContext(ctx, "UPDATE maintenance_gc SET done=TRUE WHERE job_id=? AND batch_id=? AND suffix=?", j.ID, v.id, v.suffix); err != nil {
			return err
		}
	}
	var left int64
	if err = s.db.QueryRowContext(ctx, "SELECT count(*) FROM maintenance_gc WHERE job_id=? AND NOT done", j.ID).Scan(&left); err != nil {
		return err
	}
	if left == 0 {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, "DELETE FROM maintenance_rows WHERE job_id=?", j.ID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE maintenance_jobs SET state='complete',completed_at=? WHERE job_id=?", time.Now().UTC().Format(time.RFC3339Nano), j.ID); err != nil {
			return err
		}
		return tx.Commit()
	}
	return nil
}

func (s *Store) verifyCompaction(ctx context.Context, where, dest string) error {
	return s.verifyCompactionFrom(ctx, "revisions", where, dest)
}

func (s *Store) verifyCompactionFrom(ctx context.Context, source, where, dest string) error {
	columns := []string{"tenant_id", "record_id", "revision", "snapshot", "payload_hash", "data", "metadata", "deleted", "ingested_at", "source_observed_at"}
	var expected, parquet, raw []string
	for _, name := range columns {
		expected = append(expected, "CAST("+name+" AS VARCHAR)")
		parquet = append(parquet, "CAST("+name+" AS VARCHAR)")
		jsonName := name
		if name == "data" || name == "metadata" {
			jsonName += "_json"
		}
		raw = append(raw, "json_extract_string(json,"+literal("/"+jsonName)+")")
	}
	baseline := "SELECT " + strings.Join(expected, ",") + " FROM " + source + " WHERE " + where
	for _, actual := range []string{
		"SELECT " + strings.Join(parquet, ",") + " FROM read_parquet(" + literal(dest+".parquet") + ")",
		"SELECT " + strings.Join(raw, ",") + " FROM read_json_objects(" + literal(dest+".jsonl.zst") + ")",
	} {
		var difference int64
		query := "SELECT count(*) FROM ((" + baseline + " EXCEPT ALL " + actual + ") UNION ALL (" + actual + " EXCEPT ALL " + baseline + ")) differences"
		if err := s.db.QueryRowContext(ctx, query).Scan(&difference); err != nil {
			return err
		}
		if difference != 0 {
			return fmt.Errorf("compaction content verification failed")
		}
	}
	return nil
}
