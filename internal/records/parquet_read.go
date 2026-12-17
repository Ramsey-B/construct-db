package records

import (
	"context"
	"fmt"
	"strings"
)

const maxQueryArchiveFiles = 128

type archiveFile struct{ id, path string }
type parquetRead struct {
	plan     Plan
	files    []archiveFile
	excluded []string
}

// Physical routing is operator configuration, not part of the model's plan DSL.
// The zero-value Store mode retains the embedded-heads reference implementation.
func (s *Store) SetQueryReadMode(mode string) error {
	if mode != "heads" && mode != "parquet" {
		return fmt.Errorf("QUERY_READ_MODE must be heads or parquet")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if mode == "heads" {
		if err := s.requireResidentHeads(context.Background()); err != nil {
			return err
		}
	}
	s.queryReadMode = mode
	return nil
}

func (r *parquetRead) pointers(c *compiler) string {
	scope := "h.tenant_id=" + c.bind(r.plan.TenantID) + " AND NOT h.deleted"
	if len(r.excluded) > 0 {
		ids := make([]string, 0, len(r.excluded))
		for _, id := range r.excluded {
			ids = append(ids, c.bind(id))
		}
		scope += " AND (b.batch_id IS NULL OR b.state!='published' OR b.batch_id NOT IN (" + strings.Join(ids, ",") + "))"
	}
	if len(r.plan.Scope.Collections) > 0 {
		var values []string
		for _, v := range r.plan.Scope.Collections {
			values = append(values, c.bind(v))
		}
		scope += " AND json_type(h.metadata,'$.collection')='VARCHAR' AND json_extract_string(h.metadata,'$.collection') IN (" + strings.Join(values, ",") + ")"
	}
	if len(r.plan.Scope.CohortIDs) > 0 {
		var values []string
		for _, v := range r.plan.Scope.CohortIDs {
			values = append(values, c.bind(v))
		}
		scope += " AND p.cohort_id IN (" + strings.Join(values, ",") + ")"
	}
	return `SELECT h.tenant_id,h.record_id,h.revision,h.payload_hash,h.metadata,h.deleted,r.snapshot AS revision_snapshot,
 r.flush_batch AS batch_id,CASE WHEN b.state='published' THEN b.destination || '.parquet' ELSE NULL END AS archive_file,
 CASE WHEN b.state='published' THEN NULL ELSE h.data END AS overlay_data,
 (r.record_id IS NULL OR (r.flush_batch IS NOT NULL AND (b.batch_id IS NULL OR b.state NOT IN ('published','staged')))
 OR (coalesce(b.state,'')!='published' AND h.data IS NULL)) AS invalid_pointer
 FROM heads h JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id
 LEFT JOIN revisions r ON r.tenant_id=h.tenant_id AND r.record_id=h.record_id AND r.revision=h.revision
 LEFT JOIN flush_batches b ON b.batch_id=r.flush_batch WHERE ` + scope
}

// Resolve only files referenced by current revisions in the explicit scope.
// Historical-only batches and retired/staged outputs never enter the file list.
func (s *Store) resolveParquetRead(ctx context.Context, v *Validation) error {
	r := &parquetRead{plan: v.Plan}
	c := compiler{}
	pointers := r.pointers(&c)
	var invalid int64
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FILTER(WHERE archive_file IS NULL),count(*) FILTER(WHERE invalid_pointer) FROM ("+pointers+") pointers", c.args...).Scan(&v.OverlayRecords, &invalid); err != nil {
		return err
	}
	if invalid > 0 {
		return problem("archive_mismatch", "current revision has an invalid archive pointer")
	}
	rows, err := s.db.QueryContext(ctx, "SELECT DISTINCT batch_id,archive_file FROM ("+pointers+") pointers WHERE archive_file IS NOT NULL ORDER BY batch_id LIMIT 4097", c.args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		var f archiveFile
		if err = rows.Scan(&f.id, &f.path); err != nil {
			rows.Close()
			return err
		}
		r.files = append(r.files, f)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(r.files) > 4096 {
		return problem("budget_exceeded", "query exceeds 4096 candidate archive files before pruning")
	}
	if err = s.pruneArchives(ctx, r, v); err != nil {
		return err
	}
	if len(r.files) > maxQueryArchiveFiles {
		return problem("budget_exceeded", "query references more than 128 archive files; narrow scope or compact archives")
	}
	for _, f := range r.files {
		dest := strings.TrimSuffix(f.path, ".parquet")
		root := strings.TrimSuffix(dest, "/"+f.id)
		if strings.ContainsAny(f.path, "*?[]") || ownedDestination(root, dest, f.id) != nil {
			return problem("archive_mismatch", "catalog contains a nonliteral or unowned archive path")
		}
	}
	if len(r.files) > 0 {
		var ids []string
		for _, f := range r.files {
			ids = append(ids, f.id)
		}
		if v.EstimatedArchiveBytes, err = s.archiveBytesLocked(ctx, ids); err != nil {
			return err
		}
		// Charge complete files, including history, for integrity verification and
		// the result scan. This is logical input accounting, not measured disk I/O.
		if v.EstimatedArchiveBytes > (v.Plan.Limits.MaxScanBytes-v.EstimatedScanBytes)/2 {
			return problem("budget_exceeded", "current rows plus two whole-archive passes exceed max_scan_bytes")
		}
		v.EstimatedScanBytes += 2 * v.EstimatedArchiveBytes
	}
	v.ParquetFiles = len(r.files)
	v.ExecutionRoute = "duckdb-parquet-overlay"
	v.read = r
	return nil
}

func (r *parquetRead) prefix(c *compiler) string {
	pointers := r.pointers(c)
	if len(r.files) == 0 {
		return `WITH query_heads AS (SELECT tenant_id,record_id,revision,overlay_data AS data,metadata,deleted FROM (` + pointers + `) pointers WHERE archive_file IS NULL) `
	}
	var files []string
	for _, f := range r.files {
		files = append(files, c.bind(f.path))
	}
	return `WITH query_pointers AS (` + pointers + `), query_archives AS (
 SELECT * FROM read_parquet([` + strings.Join(files, ",") + `],filename=true,union_by_name=true,hive_partitioning=false)
), query_heads AS (
 SELECT e.tenant_id,e.record_id,e.revision,CAST(a.data AS VARCHAR) AS data,CAST(a.metadata AS VARCHAR) AS metadata,a.deleted
 FROM query_pointers e JOIN query_archives a ON a.tenant_id=e.tenant_id AND a.record_id=e.record_id AND a.revision=e.revision AND a.filename=e.archive_file
 UNION ALL
 SELECT tenant_id,record_id,revision,overlay_data AS data,metadata,deleted FROM query_pointers WHERE archive_file IS NULL
) `
}

// Fail closed on missing, duplicated, or altered current rows. Hash the actual
// payload, not merely the stored hash column. Maintenance and writes hold the
// same mutex, so the resolved file set cannot be retired between these scans.
func (r *parquetRead) verify(ctx context.Context, s *Store) error {
	if len(r.files) == 0 {
		return nil
	}
	c := compiler{}
	prefix := r.prefix(&c)
	var invalid int64
	query := prefix + `SELECT count(*) FROM (
 SELECT e.tenant_id,e.record_id,e.revision,count(a.record_id) AS matches,
 count(*) FILTER(WHERE a.deleted=FALSE AND a.payload_hash=e.payload_hash AND 'sha256:' || sha256(CAST(a.data AS VARCHAR))=e.payload_hash
 AND CAST(a.metadata AS VARCHAR)=e.metadata AND a.snapshot=e.revision_snapshot) AS valid
 FROM query_pointers e LEFT JOIN query_archives a ON a.tenant_id=e.tenant_id AND a.record_id=e.record_id AND a.revision=e.revision AND a.filename=e.archive_file
 WHERE e.archive_file IS NOT NULL GROUP BY e.tenant_id,e.record_id,e.revision
) checked WHERE matches!=1 OR valid!=1`
	if err := s.db.QueryRowContext(ctx, query, c.args...).Scan(&invalid); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return problem("archive_unavailable", "cannot read required archive files; no local-head fallback was used")
	}
	if invalid != 0 {
		return problem("archive_mismatch", "archive current rows are missing, duplicated, or differ from committed records")
	}
	return nil
}
