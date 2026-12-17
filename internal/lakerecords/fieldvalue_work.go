package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// fieldValueWorkDDL is control metadata only. Scalar occurrences and value
// postings remain bucket-backed Iceberg/Parquet data. One row schedules a
// collection; one coalesced change row retains the newest published revision
// and, only while a job needs it, that job's older revision. No JSON lives here.
const fieldValueWorkDDL = `CREATE TABLE IF NOT EXISTS lake_admission.field_value_work (
 namespace TEXT NOT NULL, scope TEXT NOT NULL,
 requested BIGINT NOT NULL DEFAULT 1 CHECK(requested>0),
 completed BIGINT NOT NULL DEFAULT 0 CHECK(completed>=0 AND completed<=requested),
 backfill_required BOOLEAN NOT NULL DEFAULT true,
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 coverage_status TEXT NOT NULL DEFAULT 'missing' CHECK(coverage_status IN ('missing','incomplete','complete')),
 source_table_uuid TEXT, source_snapshot TEXT, derived_table_name TEXT, derived_table_uuid TEXT, derived_snapshot TEXT,
 posting_table_name TEXT, posting_table_uuid TEXT, posting_snapshot TEXT,
 expected_records BIGINT NOT NULL DEFAULT 0 CHECK(expected_records>=0),
 indexed_records BIGINT NOT NULL DEFAULT 0 CHECK(indexed_records>=0),
 extraction_version TEXT, normalization_version TEXT, digest_key_id TEXT,
 job_generation BIGINT, job_pin TEXT, job BYTEA, job_checksum TEXT,
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope),
 CHECK ((coverage_status='missing' AND source_table_uuid IS NULL AND source_snapshot IS NULL AND derived_table_name IS NULL AND derived_table_uuid IS NULL AND derived_snapshot IS NULL)
     OR (coverage_status!='missing' AND source_table_uuid IS NOT NULL AND source_snapshot IS NOT NULL AND derived_table_name IS NOT NULL AND derived_table_uuid IS NOT NULL AND derived_snapshot IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS field_value_work_pending
 ON lake_admission.field_value_work(namespace,ready_at,scope)
 WHERE backfill_required OR requested>completed;
-- One verified physical alias per collection. The extraction source is retained
-- so count/membership proofs and pinned old indexes need not be regenerated.
-- A later index publication with another source cannot inherit this alias.
CREATE TABLE IF NOT EXISTS lake_admission.field_value_equivalence (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, table_uuid TEXT NOT NULL,
 source_snapshot TEXT NOT NULL, equivalent_snapshot BIGINT NOT NULL CHECK(equivalent_snapshot>0),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
-- Avoid taking an AccessExclusiveLock on every replica startup after migration.
DO $migration$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='count_transition' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN count_transition BYTEA;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='schema_snapshot_id' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN schema_snapshot_id BIGINT CHECK(schema_snapshot_id>0);
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='derived_content_revision' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN derived_content_revision TEXT;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='query_field_coverage' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN query_field_coverage JSONB;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='schema_ready_epoch' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN schema_ready_epoch BIGINT NOT NULL DEFAULT 0 CHECK(schema_ready_epoch>=0);
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname='schema_waiting' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_work ADD COLUMN schema_waiting BOOLEAN NOT NULL DEFAULT false;
 END IF;
END $migration$;
CREATE TABLE IF NOT EXISTS lake_admission.field_value_tenant_service (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 served_turns BIGINT NOT NULL DEFAULT 0 CHECK(served_turns>=0),
 PRIMARY KEY(namespace,tenant)
);
INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant)
SELECT DISTINCT namespace,tenant FROM lake_admission.collections
ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS lake_admission.field_value_shards (
 namespace TEXT NOT NULL, table_name TEXT NOT NULL,
 table_uuid TEXT NOT NULL, observed_snapshot TEXT NOT NULL,
 reclaim_state TEXT NOT NULL DEFAULT 'idle' CHECK(reclaim_state IN ('idle','compacting','expiring')),
 reclaim_generation BIGINT NOT NULL DEFAULT 0 CHECK(reclaim_generation>=0),
 commits_since_reclaim BIGINT NOT NULL DEFAULT 0 CHECK(commits_since_reclaim>=0),
 commits_since_compaction BIGINT NOT NULL DEFAULT 0 CHECK(commits_since_compaction>=0),
 compaction_due BOOLEAN NOT NULL DEFAULT false,
 writer_wait_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(namespace,table_name)
);
ALTER TABLE lake_admission.field_value_shards ADD COLUMN IF NOT EXISTS commits_since_reclaim BIGINT NOT NULL DEFAULT 0 CHECK(commits_since_reclaim>=0);
DO $migration$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_shards'::regclass AND attname='compaction_due' AND NOT attisdropped) THEN
  IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_shards'::regclass AND attname='posting_compaction_due' AND NOT attisdropped) THEN
   ALTER TABLE lake_admission.field_value_shards RENAME COLUMN posting_compaction_due TO compaction_due;
  ELSE
   ALTER TABLE lake_admission.field_value_shards ADD COLUMN compaction_due BOOLEAN NOT NULL DEFAULT false;
  END IF;
  -- Existing occurrence files were never eligible for automatic compaction.
  -- Enqueue them once, preserving every existing posting request and fence.
  UPDATE lake_admission.field_value_shards SET compaction_due=true
  WHERE table_name NOT LIKE '%\_p' ESCAPE '\';
 END IF;
END $migration$;
DO $migration$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_shards'::regclass AND attname='commits_since_compaction' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_shards ADD COLUMN commits_since_compaction BIGINT NOT NULL DEFAULT 0 CHECK(commits_since_compaction>=0);
  -- Preserve admitted work; future writes count only since a completed compaction.
  UPDATE lake_admission.field_value_shards SET commits_since_compaction=CASE WHEN compaction_due THEN 32 ELSE 0 END;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_shards'::regclass AND attname='writer_wait_until' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_shards ADD COLUMN writer_wait_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity';
 END IF;
END $migration$;

DO $migration$
DECLARE constraint_name TEXT;
BEGIN
 SELECT conname INTO constraint_name FROM pg_constraint
 WHERE conrelid='lake_admission.field_value_shards'::regclass AND contype='c'
 AND pg_get_constraintdef(oid) LIKE '%reclaim_state%' LIMIT 1;
 IF constraint_name IS NOT NULL AND position('compacting' in pg_get_constraintdef((
  SELECT oid FROM pg_constraint WHERE conrelid='lake_admission.field_value_shards'::regclass AND conname=constraint_name
 )))=0 THEN
  EXECUTE format('ALTER TABLE lake_admission.field_value_shards DROP CONSTRAINT %I',constraint_name);
  ALTER TABLE lake_admission.field_value_shards ADD CONSTRAINT field_value_shards_reclaim_state_check
   CHECK(reclaim_state IN ('idle','compacting','expiring'));
 END IF;
END $migration$;
ALTER TABLE lake_admission.field_value_work ADD COLUMN IF NOT EXISTS posting_content_revision TEXT;
UPDATE lake_admission.field_value_work SET posting_content_revision=posting_snapshot
WHERE coverage_status='complete' AND posting_content_revision IS NULL AND posting_snapshot IS NOT NULL;
CREATE TABLE IF NOT EXISTS lake_admission.field_value_pins (
 namespace TEXT NOT NULL, token TEXT NOT NULL, scope TEXT NOT NULL,
 table_name TEXT NOT NULL, table_uuid TEXT NOT NULL, snapshot TEXT NOT NULL,
 metadata_location TEXT,
 until_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '60 seconds',
 PRIMARY KEY(namespace,token),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope),
 FOREIGN KEY(namespace,table_name) REFERENCES lake_admission.field_value_shards(namespace,table_name)
);
CREATE INDEX IF NOT EXISTS field_value_pin_table
 ON lake_admission.field_value_pins(namespace,table_name,snapshot);
CREATE INDEX IF NOT EXISTS field_value_pin_scope
 ON lake_admission.field_value_pins(namespace,table_name,scope);
CREATE TABLE IF NOT EXISTS lake_admission.field_value_uses (
 namespace TEXT NOT NULL, token TEXT NOT NULL, execution TEXT NOT NULL,
 PRIMARY KEY(namespace,token,execution),
 FOREIGN KEY(namespace,token) REFERENCES lake_admission.field_value_pins(namespace,token)
);
CREATE TABLE IF NOT EXISTS lake_admission.field_value_writes (
 namespace TEXT NOT NULL, table_name TEXT NOT NULL, token TEXT NOT NULL,
 until_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '2 minutes',
 PRIMARY KEY(namespace,table_name,token),
 FOREIGN KEY(namespace,table_name) REFERENCES lake_admission.field_value_shards(namespace,table_name)
);
CREATE INDEX IF NOT EXISTS field_value_write_expiry
 ON lake_admission.field_value_writes(namespace,table_name,until_at);
CREATE TABLE IF NOT EXISTS lake_admission.field_value_reclaims (
 namespace TEXT NOT NULL, table_name TEXT NOT NULL,
 generation BIGINT NOT NULL CHECK(generation>0),
 state TEXT NOT NULL CHECK(state IN ('prepared','expiring','retained','deleting','settled')),
 frozen BYTEA NOT NULL CHECK(octet_length(frozen)<=4194304),
 deleted_objects INTEGER NOT NULL DEFAULT 0 CHECK(deleted_objects BETWEEN 0 AND 2048),
 PRIMARY KEY(namespace,table_name),
 FOREIGN KEY(namespace,table_name) REFERENCES lake_admission.field_value_shards(namespace,table_name)
);
-- Exact snapshots frozen BEFORE planning/expiration. New readers of these cuts
-- cannot expand the retention set, including after a planner process restarts.
CREATE TABLE IF NOT EXISTS lake_admission.field_value_reclaim_protections (
 namespace TEXT NOT NULL,table_name TEXT NOT NULL,generation BIGINT NOT NULL CHECK(generation>0),
 table_uuid TEXT NOT NULL,snapshot TEXT NOT NULL,
 PRIMARY KEY(namespace,table_name,generation,table_uuid,snapshot),
 FOREIGN KEY(namespace,table_name) REFERENCES lake_admission.field_value_shards(namespace,table_name)
);
CREATE INDEX IF NOT EXISTS field_value_reclaim_pending
 ON lake_admission.field_value_reclaims(namespace,table_name)
 WHERE state!='settled';
DO $migration$
DECLARE constraint_name TEXT;
BEGIN
 SELECT conname INTO constraint_name FROM pg_constraint
 WHERE conrelid='lake_admission.field_value_reclaims'::regclass AND contype='c'
 AND pg_get_constraintdef(oid) LIKE '%deleted_objects%' LIMIT 1;
 IF constraint_name IS NOT NULL AND position('2048' in pg_get_constraintdef((
  SELECT oid FROM pg_constraint WHERE conrelid='lake_admission.field_value_reclaims'::regclass AND conname=constraint_name
 )))=0 THEN
  EXECUTE format('ALTER TABLE lake_admission.field_value_reclaims DROP CONSTRAINT %I',constraint_name);
  ALTER TABLE lake_admission.field_value_reclaims ADD CONSTRAINT field_value_reclaims_deleted_objects_check
   CHECK(deleted_objects BETWEEN 0 AND 2048);
 END IF;
END $migration$;
CREATE TABLE IF NOT EXISTS lake_admission.field_value_changes (
 namespace TEXT NOT NULL, scope TEXT NOT NULL,
 record_hash TEXT NOT NULL, record_id TEXT NOT NULL,
 record_revision BIGINT NOT NULL CHECK(record_revision>0),
 deleted BOOLEAN NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 PRIMARY KEY(namespace,scope,record_hash),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.field_value_work(namespace,scope)
);
CREATE INDEX IF NOT EXISTS field_value_changes_due
 ON lake_admission.field_value_changes(namespace,scope,generation,record_hash);
DO $migration$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_changes'::regclass AND attname='retained_generation' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.field_value_changes
   ADD COLUMN retained_generation BIGINT,
   ADD COLUMN retained_revision BIGINT,
   ADD COLUMN retained_deleted BOOLEAN;
 END IF;
END $migration$;
-- v1 could advertise an entire source after processing only one 128-key
-- incremental page. Retain physical history, withdraw unsafe coverage, and let
-- the normal bounded rebuild repair it. No raw records or query pins are reset.
UPDATE lake_admission.field_value_work SET coverage_status='incomplete',
 backfill_required=true,requested=requested+1,ready_at=clock_timestamp()
WHERE coverage_status='complete' AND query_field_coverage->>'version'='query-fields-v1';
DO $migration$
DECLARE column_name TEXT;
BEGIN
 FOREACH column_name IN ARRAY ARRAY['derived_table_name','derived_table_uuid','posting_table_name','posting_table_uuid','posting_snapshot','expected_records','indexed_records','job_generation','job_pin','job','job_checksum'] LOOP
  IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.field_value_work'::regclass AND attname=column_name AND NOT attisdropped) THEN
   EXECUTE format('ALTER TABLE lake_admission.field_value_work ADD COLUMN %I %s',column_name,
    CASE column_name WHEN 'job_generation' THEN 'BIGINT' WHEN 'expected_records' THEN 'BIGINT NOT NULL DEFAULT 0' WHEN 'indexed_records' THEN 'BIGINT NOT NULL DEFAULT 0' WHEN 'job' THEN 'BYTEA' ELSE 'TEXT' END);
  END IF;
 END LOOP;
END $migration$;
UPDATE lake_admission.field_value_work SET
 backfill_required=true,coverage_status='missing',source_table_uuid=NULL,source_snapshot=NULL,
 derived_table_uuid=NULL,derived_snapshot=NULL,expected_records=0,indexed_records=0,
 posting_table_name=NULL,posting_table_uuid=NULL,posting_snapshot=NULL,
 extraction_version=NULL,normalization_version=NULL,digest_key_id=NULL
WHERE coverage_status!='missing' AND derived_table_name IS NULL;`

type fieldValueChange struct {
	RecordHash string `json:"record_hash"`
	RecordID   string `json:"record_id"`
	Revision   int64  `json:"record_revision"`
	Deleted    bool   `json:"deleted"`
}

type fieldValueWork struct {
	Scope            string
	Collection       jsonprofile.Collection
	Coverage         string
	DerivedTable     string
	PostingTable     string
	Generation       int64
	Attempt          int64
	SchemaReadyEpoch int64
	SchemaPending    bool
	Backfill         bool
	Changes          []fieldValueChange
}

const maxFieldValueChangesPerTurn = 128

// adoptFieldValueWork enrolls existing collections in bounded keyset pages.
// Newly published collections are enrolled by requestFieldValueRefresh, while
// this path makes upgrade/backfill independent of receiving another write.
func (a *Admission) adoptFieldValueWork(ctx context.Context, after string, limit int) (string, error) {
	if limit < 1 || limit > 100 || len(after) > 64 {
		return "", ErrQueryBudget
	}
	var next sql.NullString
	var registered int
	err := a.control.QueryRowContext(ctx, `WITH page AS MATERIALIZED (
 SELECT c.scope,c.tenant FROM lake_admission.collections c
 WHERE c.namespace=$1 AND c.scope>$2 ORDER BY c.scope LIMIT $3 FOR UPDATE OF c
), registered AS (
 INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant)
 SELECT DISTINCT $1,tenant FROM page ON CONFLICT DO NOTHING RETURNING tenant
), adopted AS (
 INSERT INTO lake_admission.field_value_work(namespace,scope)
 SELECT $1,scope FROM page ON CONFLICT DO NOTHING
)
SELECT CASE WHEN count(*)=$3 THEN max(scope) ELSE NULL END,
 (SELECT count(*) FROM registered) FROM page`,
		a.namespace, after, limit).Scan(&next, &registered)
	return next.String, err
}

// fieldValueGenerationPage returns a bounded keyset page of published coverage
// that is not already scheduled for a rebuild. The worker compares these stored
// physical routes with its configured writer routes; PostgreSQL never guesses a
// shard name or inspects bucket payloads.
func (a *Admission) fieldValueGenerationPage(ctx context.Context, after string, limit int) ([]fieldValueWork, string, error) {
	if limit < 1 || limit > 100 || len(after) > 64 {
		return nil, "", ErrQueryBudget
	}
	rows, err := a.control.QueryContext(ctx, `SELECT w.scope,c.tenant,c.collection,w.coverage_status,
 w.derived_table_name,w.posting_table_name
FROM lake_admission.field_value_work w
JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND w.scope>$2 AND w.coverage_status!='missing'
AND NOT w.backfill_required
ORDER BY w.scope LIMIT $3`, a.namespace, after, limit)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	page := make([]fieldValueWork, 0, limit)
	for rows.Next() {
		var work fieldValueWork
		if err = rows.Scan(&work.Scope, &work.Collection.TenantID, &work.Collection.CollectionID,
			&work.Coverage, &work.DerivedTable, &work.PostingTable); err != nil {
			return nil, "", err
		}
		page = append(page, work)
	}
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(page) == limit {
		next = page[len(page)-1].Scope
	}
	return page, next, nil
}

// requestFieldValueGenerationRebuild is a compare-and-swap scheduler. Multiple
// workers may audit the same page, but exactly one converts a stale route into a
// pending full backfill. The existing descriptor remains readable until Step
// owns the scope and atomically withdraws it with prepareFieldValueGeneration.
func (a *Admission) requestFieldValueGenerationRebuild(ctx context.Context, work fieldValueWork, derivedTable, postingTable string) error {
	if work.Scope == "" || !identifier.MatchString(derivedTable) || !identifier.MatchString(postingTable) {
		return ErrEvidence
	}
	if work.DerivedTable == derivedTable && work.PostingTable == postingTable {
		return nil
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
 requested=requested+1,backfill_required=true,ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND coverage_status!='missing' AND NOT backfill_required
AND derived_table_name=$3 AND posting_table_name=$4`,
		a.namespace, work.Scope, work.DerivedTable, work.PostingTable)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count > 1 {
		return errors.Join(ErrEvidence, rowsErr)
	}
	return nil
}

// claimFieldValueWork owns only scheduling. The future bucket writer must still
// capture and validate an immutable authoritative cut before reading records.
// Backfills are represented explicitly and return no incremental change page.
// Incremental turns expose at most 128 coalesced keys, independent of tenant size.
func (a *Admission) claimFieldValueWork(ctx context.Context) (fieldValueWork, bool, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return fieldValueWork{}, false, err
	}
	defer tx.Rollback()
	var work fieldValueWork
	var resuming bool
	query := `WITH candidate_tenant AS MATERIALIZED (
 SELECT s.tenant FROM lake_admission.field_value_tenant_service s
 WHERE s.namespace=$1 AND EXISTS (
  SELECT 1 FROM lake_admission.field_value_work pending
  JOIN lake_admission.collections pc USING(namespace,scope)
  WHERE pending.namespace=$1 AND pc.tenant=s.tenant
  AND (pending.backfill_required OR pending.requested>pending.completed)
  AND pending.ready_at<=statement_timestamp() AND pending.lease_until<=statement_timestamp()
 )
 ORDER BY s.served_turns,s.tenant LIMIT 1 FOR UPDATE OF s SKIP LOCKED
), candidate AS MATERIALIZED (
 SELECT w.scope,t.tenant,
   w.job_generation IS NULL AND NOT w.schema_waiting AND EXISTS (
    SELECT 1 FROM lake_admission.schema_work sw
    WHERE sw.namespace=w.namespace AND sw.scope=w.scope AND sw.requested>sw.completed
   ) AS schema_pending
 FROM lake_admission.field_value_work w
 JOIN lake_admission.collections c USING(namespace,scope)
 JOIN candidate_tenant t ON t.tenant=c.tenant
 WHERE w.namespace=$1 AND (w.backfill_required OR w.requested>w.completed)
 AND w.ready_at<=statement_timestamp() AND w.lease_until<=statement_timestamp()
 ORDER BY w.ready_at,w.scope LIMIT 1 FOR UPDATE OF c SKIP LOCKED
), claimed AS (
 UPDATE lake_admission.field_value_work w SET attempt=w.attempt+1,
 lease_until=clock_timestamp()+interval '2 minutes',schema_waiting=false
 FROM candidate c WHERE w.namespace=$1 AND w.scope=c.scope
 AND (w.backfill_required OR w.requested>w.completed)
 AND w.ready_at<=statement_timestamp() AND w.lease_until<=statement_timestamp()
	 RETURNING w.scope,w.coverage_status,w.derived_table_name,w.posting_table_name,
	 COALESCE(w.job_generation,w.requested) AS generation,w.attempt,w.backfill_required,w.schema_ready_epoch,
	 w.job_generation IS NOT NULL AS resuming,c.schema_pending
), served AS (
 UPDATE lake_admission.field_value_tenant_service s
 SET served_turns=s.served_turns+1
 FROM candidate_tenant t,claimed w
 WHERE s.namespace=$1 AND s.tenant=t.tenant
 RETURNING s.tenant
)
SELECT w.scope,c.tenant,c.collection,w.coverage_status,
 COALESCE(w.derived_table_name,''),COALESCE(w.posting_table_name,''),
 w.generation,w.attempt,w.backfill_required,w.schema_ready_epoch,w.resuming,w.schema_pending
FROM claimed w JOIN lake_admission.collections c ON c.namespace=$1 AND c.scope=w.scope
JOIN served s ON s.tenant=c.tenant`
	err = tx.QueryRowContext(ctx, query, a.namespace).Scan(&work.Scope, &work.Collection.TenantID,
		&work.Collection.CollectionID, &work.Coverage, &work.DerivedTable, &work.PostingTable,
		&work.Generation, &work.Attempt, &work.Backfill, &work.SchemaReadyEpoch, &resuming, &work.SchemaPending)
	if errors.Is(err, sql.ErrNoRows) {
		return fieldValueWork{}, false, nil
	}
	if err != nil {
		return fieldValueWork{}, false, err
	}
	// A saved job owns an immutable change list and source pin, validated by
	// openFieldValueJob. New writes may have coalesced every older queue entry
	// away. Re-reading that queue can reject a valid retry and roll back tenant
	// fairness on every claim, starving unrelated work. Only new jobs read it.
	if !work.Backfill && !resuming {
		rows, rowsErr := tx.QueryContext(ctx, `SELECT record_hash,record_id,record_revision,deleted
FROM lake_admission.field_value_changes
WHERE namespace=$1 AND scope=$2 AND generation<=$3
ORDER BY record_hash LIMIT $4`, a.namespace, work.Scope, work.Generation, maxFieldValueChangesPerTurn)
		if rowsErr != nil {
			return fieldValueWork{}, false, rowsErr
		}
		for rows.Next() {
			var change fieldValueChange
			if rowsErr = rows.Scan(&change.RecordHash, &change.RecordID, &change.Revision, &change.Deleted); rowsErr != nil {
				rows.Close()
				return fieldValueWork{}, false, rowsErr
			}
			work.Changes = append(work.Changes, change)
		}
		rowsErr = rows.Err()
		rows.Close()
		if rowsErr != nil {
			return fieldValueWork{}, false, rowsErr
		}
		if len(work.Changes) == 0 {
			return fieldValueWork{}, false, ErrEvidence
		}
	}
	if err = tx.Commit(); err != nil {
		return fieldValueWork{}, false, err
	}
	return work, true, nil
}

func (a *Admission) releaseFieldValueWork(ctx context.Context, work fieldValueWork, delay time.Duration) error {
	if work.Scope == "" || work.Generation < 1 || work.Attempt < 1 || delay < 0 || delay > time.Minute {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET lease_until='-infinity',schema_waiting=false,ready_at=clock_timestamp()+$5::bigint*interval '1 microsecond'
WHERE namespace=$1 AND scope=$2 AND requested>=$3 AND attempt=$4 AND lease_until>clock_timestamp()`,
		a.namespace, work.Scope, work.Generation, work.Attempt, delay.Microseconds())
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	return nil
}

// requestFieldValueRefresh commits with authoritative receipt completion. It
// never extracts JSON or writes the derived lake table. Initial enrollment sets
// backfill_required. Later publications collapse repeated changes for one record
// to its newest authoritative revision, so a slow derived worker cannot create
// unbounded duplicate work for a hot key.
func (a *Admission) requestFieldValueRefresh(ctx context.Context, tx *sql.Tx, w admissionWork) error {
	if w.scope == "" || len(w.mutations) == 0 || len(w.mutations) != len(w.plans) {
		return ErrEvidence
	}
	changes := make([]fieldValueChange, 0, len(w.mutations))
	for i, mutation := range w.mutations {
		plan := w.plans[i]
		if mutation.Key.RecordID == "" || plan.Revision < 1 {
			return ErrEvidence
		}
		if plan.Unchanged {
			continue
		}
		changes = append(changes, fieldValueChange{
			RecordHash: hashString(mutation.Key.RecordID),
			RecordID:   mutation.Key.RecordID,
			Revision:   plan.Revision,
			Deleted:    mutation.Delete,
		})
	}

	// Tenant service is durable and independent of the number of collections a
	// tenant owns. This turns claims into bounded tenant turns rather than letting
	// one large catalog monopolize the global oldest-work ordering.
	result, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant)
SELECT c.namespace,c.tenant FROM lake_admission.collections c
WHERE c.namespace=$1 AND c.scope=$2 ON CONFLICT DO NOTHING`, a.namespace, w.scope)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count > 1 {
		return errorsJoinEvidence(rowsErr)
	}

	// A no-op publication still enrolls a previously unknown collection for its
	// initial backfill. Once enrolled, no-op writes neither advance the work
	// generation nor wake an idle worker.
	var generation int64
	var jobGeneration sql.NullInt64
	// Each large refresh starts a pair of Iceberg deletes and downstream
	// projections. Batch sparse edits to multi-group collections before
	// freezing the cut. Only the first dirty write sets the deadline, so a
	// steady stream cannot keep pushing it out. A page of edits (or turns)
	// wakes it early. Never delay initial loads, recovery or backfills.
	err = tx.QueryRowContext(ctx, `INSERT INTO lake_admission.field_value_work AS f(namespace,scope)
VALUES($1,$2)
ON CONFLICT(namespace,scope) DO UPDATE SET
 requested=f.requested+CASE WHEN $3 THEN 1 ELSE 0 END,
 ready_at=CASE
   WHEN NOT $3 THEN f.ready_at
   WHEN NOT $4 OR f.indexed_records <= $5 OR f.coverage_status <> 'complete'
     OR f.backfill_required OR f.job_generation IS NOT NULL OR f.schema_waiting
     OR $6::bigint >= $7::bigint OR f.requested-f.completed+1 >= $7 THEN clock_timestamp()
   WHEN f.requested=f.completed THEN clock_timestamp()+interval '1 minute'
   ELSE f.ready_at END
RETURNING requested,job_generation`, a.namespace, w.scope, len(changes) > 0,
		a.store.projectionPreparation != nil, fieldValueGroupMaxRecords, len(changes), maxFieldValueChangesPerTurn).Scan(&generation, &jobGeneration)
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	wire, err := json.Marshal(changes)
	if err != nil {
		return err
	}
	result, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_changes
 (namespace,scope,record_hash,record_id,record_revision,deleted,generation)
SELECT $1,$2,c.record_hash,c.record_id,c.record_revision,c.deleted,$3
FROM jsonb_to_recordset($4::jsonb) AS c(record_hash TEXT,record_id TEXT,record_revision BIGINT,deleted BOOLEAN)
ON CONFLICT(namespace,scope,record_hash) DO UPDATE SET
 retained_generation=CASE WHEN lake_admission.field_value_changes.generation<=$5 THEN lake_admission.field_value_changes.generation ELSE lake_admission.field_value_changes.retained_generation END,
 retained_revision=CASE WHEN lake_admission.field_value_changes.generation<=$5 THEN lake_admission.field_value_changes.record_revision ELSE lake_admission.field_value_changes.retained_revision END,
 retained_deleted=CASE WHEN lake_admission.field_value_changes.generation<=$5 THEN lake_admission.field_value_changes.deleted ELSE lake_admission.field_value_changes.retained_deleted END,
 record_id=excluded.record_id,record_revision=excluded.record_revision,
 deleted=excluded.deleted,generation=excluded.generation
WHERE excluded.record_revision>lake_admission.field_value_changes.record_revision`,
		a.namespace, w.scope, generation, string(wire), jobGeneration)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != int64(len(changes)) {
		return errorsJoinEvidence(rowsErr)
	}
	return nil
}

// requestFieldValueBackfill enrolls a collection whose initial image was
// published without per-record admission work. Bulk import deliberately has no
// PostgreSQL change row per record; the protected lake snapshot is the bounded
// source for its initial occurrence/posting build.
func (a *Admission) requestFieldValueBackfill(ctx context.Context, tx *sql.Tx, scope string) error {
	result, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant)
SELECT c.namespace,c.tenant FROM lake_admission.collections c
WHERE c.namespace=$1 AND c.scope=$2 ON CONFLICT DO NOTHING`, a.namespace, scope)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count > 1 {
		return errorsJoinEvidence(rowsErr)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope) VALUES($1,$2)
ON CONFLICT(namespace,scope) DO UPDATE SET
 requested=lake_admission.field_value_work.requested+1,
 backfill_required=true,ready_at=clock_timestamp()`, a.namespace, scope)
	return err
}

// errorsJoinEvidence keeps SQL row-count corruption distinguishable from a
// transient database error without making field-value scheduling a new public
// error surface.
func errorsJoinEvidence(err error) error {
	return errors.Join(ErrEvidence, err)
}
