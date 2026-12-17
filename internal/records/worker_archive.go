package records

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const maxWorkerArchiveBytes int64 = 256 * 1024 * 1024

// Called with exclusive store ownership (worker or foreground preflight). Materialize once, verify the entire
// selected revision set (including history/tombstones), then consume only that
// private copy. An external object change cannot alter a verified build/export.
// The cap is logical bytes, not a hard native-memory or physical-I/O guarantee.
func (s *Store) stageWorkerArchives(ctx context.Context, ids []string) error {
	size, err := s.archiveBytesLocked(ctx, ids)
	if err != nil {
		return err
	}
	if len(ids) == 0 || size > maxWorkerArchiveBytes {
		return problem("budget_exceeded", "background archive inputs must fit 256 MiB logical bytes")
	}
	var files, keys []string
	var expected int64
	for _, id := range ids {
		var destination string
		var count int64
		if err = s.db.QueryRowContext(ctx, "SELECT destination,row_count FROM flush_batches WHERE batch_id=? AND state='published'", id).Scan(&destination, &count); err != nil {
			return err
		}
		root := strings.TrimSuffix(destination, "/"+id)
		if strings.ContainsAny(destination, "*?[]") || ownedDestination(root, destination, id) != nil {
			return problem("archive_mismatch", "invalid background archive path")
		}
		files, keys = append(files, literal(destination+".parquet")), append(keys, literal(id))
		expected += count // Positive counts and total are already byte-cap checked.
	}
	query := `CREATE OR REPLACE TEMP TABLE worker_archive_rows AS SELECT
 tenant_id,record_id,revision,snapshot,payload_hash,
 CASE WHEN octet_length(encode(CAST(data AS VARCHAR)))<=` + fmt.Sprint(MaxRecordBytes) + ` THEN CAST(data AS VARCHAR) END AS data,
 CASE WHEN octet_length(encode(CAST(metadata AS VARCHAR)))<=` + fmt.Sprint(MaxRecordBytes) + ` THEN CAST(metadata AS VARCHAR) END AS metadata,
 deleted,ingested_at,source_observed_at,filename
FROM read_parquet([` + strings.Join(files, ",") + `],filename=true,union_by_name=true,hive_partitioning=false) LIMIT ` + fmt.Sprint(expected+1)
	if _, err = s.db.ExecContext(ctx, query); err != nil {
		return pointArchiveError(ctx)
	}
	var actual, matched, valid int64
	err = s.db.QueryRowContext(ctx, `WITH expected AS (
 SELECT r.tenant_id,r.record_id,r.revision,r.snapshot,r.payload_hash,r.metadata,r.deleted,r.ingested_at,r.source_observed_at,
 r.payload_bytes,r.metadata_bytes,b.destination||'.parquet' AS filename
 FROM revisions r JOIN flush_batches b ON r.flush_batch=b.batch_id WHERE b.batch_id IN (`+strings.Join(keys, ",")+`)
), checked AS (
 SELECT e.tenant_id,e.record_id,e.revision,count(a.record_id) AS matches,
 count(*) FILTER(WHERE a.snapshot=e.snapshot AND a.payload_hash=e.payload_hash
 AND ((NOT e.deleted AND 'sha256:'||sha256(a.data)=e.payload_hash) OR (e.deleted AND e.payload_hash='' AND a.data='null'))
 AND a.metadata=e.metadata AND a.deleted=e.deleted AND a.ingested_at=e.ingested_at AND a.source_observed_at=e.source_observed_at
 AND octet_length(encode(a.data))=e.payload_bytes AND octet_length(encode(a.metadata))=e.metadata_bytes) AS valid
 FROM expected e LEFT JOIN worker_archive_rows a ON a.tenant_id=e.tenant_id AND a.record_id=e.record_id AND a.revision=e.revision AND a.filename=e.filename
 GROUP BY e.tenant_id,e.record_id,e.revision
)
SELECT (SELECT count(*) FROM worker_archive_rows),count(*),count(*) FILTER(WHERE matches=1 AND valid=1) FROM checked`).Scan(&actual, &matched, &valid)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return problem("archive_mismatch", "cannot verify background archive revisions")
	}
	if actual != expected || matched != expected || valid != expected {
		return problem("archive_mismatch", "background archive revisions are missing, duplicated, or differ from committed metadata")
	}
	return nil
}

func (s *Store) clearWorkerArchives() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// A later staging operation replaces any table left by interrupted cleanup.
	_, _ = s.db.ExecContext(ctx, "DROP TABLE IF EXISTS worker_archive_rows")
}
