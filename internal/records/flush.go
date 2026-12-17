package records

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ExportConfig controls immutable archival batches used by the baseline Parquet
// query route; these are not yet an optimized typed base/delta layout.
type ExportConfig struct {
	Destination string
	MaxRows     int
	MaxBytes    int64
}
type ExportResult struct {
	BatchID  string `json:"batch_id"`
	Rows     int64  `json:"rows"`
	Manifest string `json:"manifest"`
}
type StorageStatus struct {
	QueryReadMode    string                 `json:"query_read_mode"`
	Optimizer        OptimizerStatus        `json:"optimizer"`
	Scheduler        SchedulerStatus        `json:"scheduler"`
	PendingRevisions int64                  `json:"pending_revisions"`
	PublishedBatches int64                  `json:"published_batches"`
	PendingBatches   int64                  `json:"pending_batches"`
	LastPublishedAt  *string                `json:"last_published_at"`
	Maintenance      MaintenanceStatus      `json:"maintenance"`
	PayloadResidency PayloadResidencyStatus `json:"payload_residency"`
	PayloadBudget    PayloadBudgetStatus    `json:"payload_budget"`
	Disk             DiskStatus             `json:"disk"`
}

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func InstallExtensions(ctx context.Context) error {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return err
	}
	defer db.Close()
	_, err = db.ExecContext(ctx, "INSTALL httpfs; LOAD httpfs;")
	return err
}

func (s *Store) ConfigureS3(ctx context.Context, endpoint, key, secret, region string) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || (u.Path != "" && u.Path != "/") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("object store endpoint must be an http(s) origin")
	}
	if key == "" || secret == "" {
		return fmt.Errorf("object store credentials are required")
	}
	if region == "" {
		region = "us-east-1"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Extensions are installed into the Docker image, not downloaded at startup.
	if _, err = s.db.ExecContext(ctx, "LOAD httpfs"); err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `CREATE OR REPLACE TEMPORARY SECRET object_store (TYPE S3, KEY_ID `+literal(key)+`, SECRET `+literal(secret)+`, REGION `+literal(region)+`, ENDPOINT `+literal(u.Host)+`, URL_STYLE 'path', USE_SSL `+fmt.Sprint(u.Scheme == "https")+`)`)
	if err == nil {
		s.objectClient = &objectClient{endpoint: strings.TrimRight(endpoint, "/"), key: key, secret: secret, region: region}
	}
	return err
}

func (s *Store) Status(ctx context.Context) (StorageStatus, error) {
	// Snapshot admission state at arrival, before this status call queues itself.
	scheduling := s.mu.Status()
	if err := s.mu.Foreground(ctx); err != nil {
		return StorageStatus{}, err
	}
	defer s.mu.Unlock()
	var out StorageStatus
	out.Disk = s.diskStatus()
	out.Scheduler = scheduling
	out.QueryReadMode = s.queryReadMode
	if out.QueryReadMode == "" {
		out.QueryReadMode = "heads"
	}
	err := s.db.QueryRowContext(ctx, `SELECT
(SELECT count(*) FROM revisions r LEFT JOIN flush_batches b ON b.batch_id=r.flush_batch WHERE b.state IS NULL OR b.state!='published'),
(SELECT count(*) FROM flush_batches WHERE state='published'),
(SELECT count(*) FROM flush_batches WHERE state='staged'),
(SELECT max(published_at) FROM flush_batches WHERE state='published')`).Scan(&out.PendingRevisions, &out.PublishedBatches, &out.PendingBatches, &out.LastPublishedAt)
	if err == nil {
		out.Maintenance, err = s.maintenanceStatus(ctx)
	}
	if err == nil {
		out.Optimizer, err = s.optimizerStatus(ctx)
	}
	if err == nil {
		out.PayloadResidency, err = s.payloadResidencyStatus(ctx)
	}
	if err == nil {
		out.PayloadBudget, err = s.payloadBudgetStatus(ctx)
	}
	return out, err
}

func (s *Store) Flush(ctx context.Context, cfg ExportConfig) (*ExportResult, error) {
	if cfg.Destination == "" || cfg.MaxRows < 1 || cfg.MaxBytes < 1 {
		return nil, fmt.Errorf("invalid export configuration")
	}
	workCtx, err := s.mu.Background(ctx, "flush", false)
	if err != nil {
		return nil, err
	}
	ctx = workCtx
	defer s.mu.Unlock()
	var id, tenant, dest string
	var count int64
	err = s.db.QueryRowContext(ctx, "SELECT batch_id,tenant_id,destination,row_count FROM flush_batches WHERE state='staged' ORDER BY created_at,batch_id LIMIT 1").Scan(&id, &tenant, &dest, &count)
	resuming := err == nil
	if err == sql.ErrNoRows {
		err = s.db.QueryRowContext(ctx, "SELECT tenant_id FROM revisions WHERE flush_batch IS NULL ORDER BY ingested_at,tenant_id LIMIT 1").Scan(&tenant)
		if err == sql.ErrNoRows {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		id = fmt.Sprintf("%x", randBytes())
		dest = strings.TrimRight(cfg.Destination, "/") + "/" + id
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, `UPDATE revisions SET flush_batch=? WHERE tenant_id=? AND (record_id,revision) IN (
SELECT record_id,revision FROM (
 SELECT record_id,revision, row_number() OVER w AS rn,
 sum(payload_bytes+metadata_bytes+4096) OVER w AS size
 FROM revisions WHERE tenant_id=? AND flush_batch IS NULL
 WINDOW w AS (ORDER BY snapshot,record_id,revision ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
) WHERE rn<=? AND (size<=? OR rn=1))`, id, tenant, tenant, cfg.MaxRows, cfg.MaxBytes)
		if err != nil {
			return nil, err
		}
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM revisions WHERE flush_batch=?", id).Scan(&count); err != nil {
			return nil, err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO flush_batches VALUES (?,?,?,?, 'staged',?,NULL)", id, tenant, count, dest, time.Now().UTC().Format(time.RFC3339Nano))
		if err != nil {
			return nil, err
		}
		if err = saveArchiveSize(ctx, tx, id); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	// Also covers a recovered legacy staged batch. Sizes are durable before
	// publishing; a failed export cannot make partially written objects readable.
	if resuming {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		if err = saveArchiveSize(ctx, tx, id); err != nil {
			tx.Rollback()
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
	}
	if err = s.exportBatch(ctx, id, tenant, dest, "flush_batch="+literal(id), count, nil); err != nil {
		return nil, err
	}
	_, err = s.db.ExecContext(ctx, "UPDATE flush_batches SET state='published',published_at=? WHERE batch_id=?", time.Now().UTC().Format(time.RFC3339Nano), id)
	if err != nil {
		return nil, err
	}
	return &ExportResult{BatchID: id, Rows: count, Manifest: dest + ".manifest.json"}, nil
}

func (s *Store) exportBatch(ctx context.Context, id, tenant, dest, where string, count int64, replaces []string) error {
	source := "revisions"
	if replaces != nil {
		source = "worker_archive_rows"
	}
	var missing bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+source+" WHERE ("+where+") AND (data IS NULL OR metadata IS NULL))").Scan(&missing); err != nil {
		return err
	}
	if missing {
		return problem("archive_mismatch", "cannot publish a batch with nonresident source payloads")
	}
	if !strings.HasPrefix(dest, "s3://") {
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
	}
	// Unpublished paths are deterministic and may be safely overwritten after a
	// crash. The manifest is written last; rows remain locally durable throughout.
	selectRows := `SELECT tenant_id,record_id,revision,snapshot,payload_hash,CAST(data AS JSON) AS data,CAST(metadata AS JSON) AS metadata,deleted,ingested_at,source_observed_at FROM ` + source + ` WHERE ` + where + ` ORDER BY record_id,revision`
	// COPY JSON reparses JSON-typed values and can round fractional numbers.
	// Archive canonical source text as strings so recovery remains lossless.
	rawRows := `SELECT tenant_id,record_id,revision,snapshot,payload_hash,data AS data_json,metadata AS metadata_json,deleted,ingested_at,source_observed_at FROM ` + source + ` WHERE ` + where + ` ORDER BY record_id,revision`
	for _, stmt := range []string{
		"COPY (" + rawRows + ") TO " + literal(dest+".jsonl.zst") + " (FORMAT JSON, ARRAY false, COMPRESSION ZSTD)",
		"COPY (" + selectRows + ") TO " + literal(dest+".parquet") + " (FORMAT PARQUET, COMPRESSION ZSTD)",
	} {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	var verified int64
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet("+literal(dest+".parquet")+")").Scan(&verified); err != nil {
		return err
	}
	if verified != count {
		return fmt.Errorf("export verification failed: expected %d rows, got %d", count, verified)
	}
	manifestSQL := "COPY (SELECT 2 AS manifest_version,'json-string' AS raw_payload_encoding," + literal(id) + " AS batch_id," + literal(tenant) + " AS tenant_id," + fmt.Sprint(count) + "::BIGINT AS row_count," + literal(dest+".parquet") + " AS parquet," + literal(dest+".jsonl.zst") + " AS raw) TO " + literal(dest+".manifest.json") + " (FORMAT JSON, ARRAY false)"
	if replaces != nil {
		if err := s.verifyCompactionFrom(ctx, source, where, dest); err != nil {
			return err
		}
		ids, _ := json.Marshal(replaces)
		manifestSQL = strings.Replace(manifestSQL, "2 AS manifest_version", "3 AS manifest_version,CAST("+literal(string(ids))+" AS JSON) AS replaces", 1)
	}
	_, err := s.db.ExecContext(ctx, manifestSQL)
	return err
}

func randBytes() []byte {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}
