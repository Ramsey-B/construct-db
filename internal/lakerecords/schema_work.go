package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"jsonstorage/internal/schemacatalog"
)

const schemaWorkDDL = `CREATE TABLE IF NOT EXISTS lake_admission.schema_work (
 namespace TEXT NOT NULL, scope TEXT NOT NULL,
 requested BIGINT NOT NULL DEFAULT 1 CHECK(requested>0),
 completed BIGINT NOT NULL DEFAULT 0 CHECK(completed>=0 AND completed<=requested),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 audit_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS schema_work_pending ON lake_admission.schema_work(namespace,ready_at,scope) WHERE requested>completed;
CREATE INDEX IF NOT EXISTS schema_work_audit ON lake_admission.schema_work(namespace,audit_at,scope) WHERE requested=completed;
-- Init is serialized by the existing migration advisory lock. Inspect before
-- ALTER: even ADD COLUMN IF NOT EXISTS takes AccessExclusiveLock and can deadlock
-- with a running profiler when a new API replica starts on a provisioned store.
DO $migration$
DECLARE column_name TEXT;
BEGIN
 FOREACH column_name IN ARRAY ARRAY['job_version','job_pin','job','job_checksum','superseded'] LOOP
  IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.schema_work'::regclass AND attname=column_name AND NOT attisdropped) THEN
   EXECUTE format('ALTER TABLE lake_admission.schema_work ADD COLUMN %I %s',column_name,
    CASE column_name WHEN 'job_version' THEN 'BIGINT' WHEN 'job' THEN 'BYTEA'
     WHEN 'superseded' THEN 'BOOLEAN NOT NULL DEFAULT false' ELSE 'TEXT' END);
  END IF;
 END LOOP;
END $migration$;
`

// The publication receipt and its schema notification commit together. A retry
// of an already completed immutable batch must not create another notification.
func (a *Admission) requestSchemaRefresh(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.schema_work(namespace,scope) VALUES($1,$2)
ON CONFLICT(namespace,scope) DO UPDATE SET requested=schema_work.requested+1,
ready_at=CASE WHEN schema_work.requested=schema_work.completed THEN clock_timestamp() ELSE schema_work.ready_at END`, a.namespace, scope)
	return err
}

// Adopt only missing jobs, in bounded indexed enrollment pages. Existing jobs
// keep their requested version/lease/audit time; this does not refresh every cut.
// Lock collection parents before inserting child work rows. Publication follows
// that same order; inserting first can retain a child uniqueness/FK dependency
// while waiting for a publisher that is itself trying to request schema work.
func (s *SchemaSource) AdoptRefresh(ctx context.Context, after string, limit int) (string, error) {
	if limit < 1 || limit > 100 || len(after) > 64 {
		return "", ErrQueryBudget
	}
	a := s.reader.admission
	var next sql.NullString
	err := a.control.QueryRowContext(ctx, `WITH page AS MATERIALIZED (
 SELECT c.scope FROM lake_admission.collections c WHERE c.namespace=$1 AND c.scope>$2
 ORDER BY c.scope LIMIT $3 FOR UPDATE OF c
), adopted AS (
 INSERT INTO lake_admission.schema_work(namespace,scope) SELECT $1,scope FROM page ON CONFLICT DO NOTHING
)
SELECT CASE WHEN count(*)=$3 THEN max(scope) ELSE NULL END FROM page`, a.namespace, after, limit).Scan(&next)
	return next.String, err
}

func (s *SchemaSource) ClaimRefresh(ctx context.Context, preferAudit bool) (schemacatalog.RefreshWork, bool, error) {
	for _, audit := range []bool{preferAudit, !preferAudit} {
		w, found, err := s.claimRefresh(ctx, audit)
		if err != nil || found {
			return w, found, err
		}
	}
	return schemacatalog.RefreshWork{}, false, nil
}

func (s *SchemaSource) claimRefresh(ctx context.Context, audit bool) (schemacatalog.RefreshWork, bool, error) {
	a := s.reader.admission
	// A stable statement timestamp makes due time an index range condition.
	// clock_timestamp() here forces filtering every future job on idle polls.
	// A new refresh can briefly wait for already-admitted writes so a split
	// publication burst need not profile its intermediate cut while the writer
	// is still using the same resources. ready_at is fixed by the first
	// outstanding request; further writes cannot move the five-second bound.
	// Cold and already-bound work keep their original scheduling.
	condition := `w.requested>w.completed AND w.ready_at<=statement_timestamp()
AND (w.completed=0 OR w.job_version IS NOT NULL OR w.superseded
OR c.pending=0 OR w.ready_at<=statement_timestamp()-interval '5 seconds')`
	order := "w.ready_at,w.scope"
	if audit {
		condition, order = "w.requested=w.completed AND w.job_version IS NULL AND w.audit_at<=statement_timestamp()", "w.audit_at,w.scope"
	}
	// Row leases schedule work only. Protected cuts, repository CAS and ordinary
	// query freshness checks still determine schema/result validity.
	// Lock the parent first, just like publication, refresh completion and native
	// inventory checkpoints. Skip busy collections instead of holding a work row
	// while waiting on its publisher. Recheck eligibility in UPDATE because a
	// concurrent completed claim can change the work row after candidate scanning.
	query := `WITH candidate AS MATERIALIZED (
SELECT w.scope FROM lake_admission.schema_work w
JOIN lake_admission.collections c ON c.namespace=w.namespace AND c.scope=w.scope
WHERE w.namespace=$1 AND ` + condition + `
AND w.lease_until<=statement_timestamp() ORDER BY ` + order + ` LIMIT 1 FOR UPDATE OF c SKIP LOCKED
), claimed AS (
UPDATE lake_admission.schema_work w SET attempt=w.attempt+1,
requested=CASE WHEN w.requested=w.completed THEN w.requested+1 ELSE w.requested END,
lease_until=clock_timestamp()+($2 * interval '1 millisecond')
FROM candidate picked JOIN lake_admission.collections c ON c.namespace=$1 AND c.scope=picked.scope
WHERE w.namespace=$1 AND w.scope=c.scope AND ` + condition + ` AND w.lease_until<=statement_timestamp()
RETURNING w.scope,COALESCE(w.job_version,w.requested) AS requested,w.attempt
)
SELECT c.tenant,c.collection,w.requested,w.attempt FROM claimed w
JOIN lake_admission.collections c ON c.namespace=$1 AND c.scope=w.scope`
	var w schemacatalog.RefreshWork
	w.Audit = audit
	err := a.control.QueryRowContext(ctx, query, a.namespace, s.workLease.Milliseconds()).Scan(&w.Collection.TenantID, &w.Collection.CollectionID, &w.Version, &w.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return w, false, nil
	}
	return w, err == nil, err
}

func (s *SchemaSource) FinishRefresh(ctx context.Context, w schemacatalog.RefreshWork, complete bool, delay time.Duration) error {
	if w.Collection.Validate() != nil || w.Version < 1 || w.Attempt < 1 || delay < 0 || delay > time.Minute {
		return ErrQueryBudget
	}
	a := s.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	job, _, err := s.lockRefresh(ctx, tx, w)
	if err != nil {
		return err
	}
	if complete && job != nil {
		if err = s.releaseRefresh(ctx, tx, w, *job); err != nil {
			return err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.schema_work
SET completed=CASE WHEN $5 THEN GREATEST(completed,$3) ELSE completed END,
lease_until='-infinity', ready_at=clock_timestamp()+$6::bigint*interval '1 microsecond',
superseded=superseded AND NOT $5,
audit_at=CASE WHEN $5 THEN clock_timestamp()+interval '5 minutes' ELSE audit_at END
WHERE namespace=$1 AND scope=$2 AND attempt=$4 AND requested>=$3 AND lease_until>clock_timestamp()`,
		a.namespace, scopeKey(w.Collection), w.Version, w.Attempt, complete, delay.Microseconds())
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return schemacatalog.ErrConflict
	}
	if complete {
		// Scheduling hint only: source/coverage validation remains in the worker.
		// Commit with completion so rollback cannot leak a readiness notification.
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET schema_ready_epoch=schema_ready_epoch+1,
ready_at=CASE WHEN schema_waiting THEN LEAST(ready_at,clock_timestamp()) ELSE ready_at END,
schema_waiting=false
WHERE namespace=$1 AND scope=$2 AND (backfill_required OR requested>completed)`, a.namespace, scopeKey(w.Collection)); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	// Audits also finish when schema content is unchanged. Reclaim obsolete
	// inventory pages then, so cleanup does not require another source mutation.
	return (&schemaSnapshot{reader: s.reader, collection: w.Collection}).pruneInventory(ctx)
}

var _ schemacatalog.RefreshQueue = (*SchemaSource)(nil)
