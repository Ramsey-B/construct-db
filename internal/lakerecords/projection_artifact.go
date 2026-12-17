package lakerecords

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const projectionArtifactVersion = queryspec.ScalarArtifactVersion

// Shared bounded-group policy for scalar and typed-array artifacts. Layout
// identity prevents reuse of incompatible units without invalidating pinned
// historical publications. Joint qualification is recorded in ROADMAP.
const projectionPhysicalLayoutVersion = "record-id-sorted-rg8192-hash-summary-v1"

// Both scalar and typed-array writers use the same physical policy.
const projectionParquetOptions = "FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192"

const projectionArtifactDDL = `CREATE TABLE IF NOT EXISTS lake_admission.projection_artifact_work (
 namespace TEXT NOT NULL, scope TEXT NOT NULL,
 requested BIGINT NOT NULL DEFAULT 1 CHECK(requested>0),
 completed BIGINT NOT NULL DEFAULT 0 CHECK(completed>=0 AND completed<=requested),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '2 seconds',
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS projection_artifact_pending ON lake_admission.projection_artifact_work(namespace,ready_at,scope) WHERE requested>completed;
ALTER TABLE lake_admission.projection_artifact_work ADD COLUMN IF NOT EXISTS job_version BIGINT;
ALTER TABLE lake_admission.projection_artifact_work ADD COLUMN IF NOT EXISTS job_pin TEXT;
ALTER TABLE lake_admission.projection_artifact_work ADD COLUMN IF NOT EXISTS job BYTEA;
ALTER TABLE lake_admission.projection_artifact_work ADD COLUMN IF NOT EXISTS job_checksum TEXT;
CREATE TABLE IF NOT EXISTS lake_admission.projection_artifacts (
 namespace TEXT NOT NULL, scope TEXT NOT NULL,
 version TEXT NOT NULL, table_uuid TEXT NOT NULL, snapshot_id BIGINT NOT NULL CHECK(snapshot_id>0),
 location TEXT NOT NULL, layout_hash TEXT NOT NULL, row_count BIGINT NOT NULL CHECK(row_count>=0),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.projection_artifact_objects (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, location TEXT NOT NULL,
 version TEXT NOT NULL, table_uuid TEXT NOT NULL, snapshot_id BIGINT NOT NULL CHECK(snapshot_id>0),
 layout_hash TEXT NOT NULL, work_attempt BIGINT NOT NULL CHECK(work_attempt>=0),
 state TEXT NOT NULL CHECK(state IN ('building','current','reclaim','deleting')),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,location),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS projection_artifact_reclaim ON lake_admission.projection_artifact_objects(namespace,ready_at,scope,location)
 WHERE state IN ('reclaim','deleting');
ALTER TABLE lake_admission.projection_artifacts ADD COLUMN IF NOT EXISTS file_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.projection_artifacts ADD COLUMN IF NOT EXISTS files_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS unit_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS unit_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS row_count BIGINT CHECK(row_count>=0);
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS unit_validation_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS physical_layout_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS record_id_min TEXT;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS record_id_max TEXT;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS identity_range_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS record_hash_and INTEGER;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS record_hash_or INTEGER;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS hash_range_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS record_identity_validation TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS range_directory_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS range_directory_bits INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS publication_binding JSONB;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS field_evidence JSONB;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS native_binding JSONB;
ALTER TABLE lake_admission.projection_artifact_objects ADD COLUMN IF NOT EXISTS registration_check_at TIMESTAMPTZ NOT NULL DEFAULT now();
CREATE INDEX IF NOT EXISTS projection_registration_pending ON lake_admission.projection_artifact_objects(namespace,registration_check_at,location)
 WHERE state='current' AND unit_id='' AND (native_binding IS NULL OR native_binding->>'ready'='false');
CREATE INDEX IF NOT EXISTS projection_artifact_unit ON lake_admission.projection_artifact_objects(namespace,scope,table_uuid,layout_hash,unit_id,unit_version)
 WHERE row_count IS NOT NULL AND unit_id<>'';
CREATE TABLE IF NOT EXISTS lake_admission.projection_artifact_files (
 namespace TEXT NOT NULL, root_location TEXT NOT NULL, ordinal BIGINT NOT NULL CHECK(ordinal>0),
 unit_id TEXT NOT NULL, unit_version TEXT NOT NULL, location TEXT NOT NULL, row_count BIGINT CHECK(row_count>=0),
 PRIMARY KEY(namespace,root_location,ordinal),
 UNIQUE(namespace,root_location,unit_id), UNIQUE(namespace,root_location,location),
 FOREIGN KEY(namespace,root_location) REFERENCES lake_admission.projection_artifact_objects(namespace,location),
 FOREIGN KEY(namespace,location) REFERENCES lake_admission.projection_artifact_objects(namespace,location)
);
CREATE INDEX IF NOT EXISTS projection_artifact_file_owner ON lake_admission.projection_artifact_files(namespace,location);
ALTER TABLE lake_admission.projection_artifact_files ADD COLUMN IF NOT EXISTS record_id_min TEXT;
ALTER TABLE lake_admission.projection_artifact_files ADD COLUMN IF NOT EXISTS record_id_max TEXT;
ALTER TABLE lake_admission.projection_artifact_files ADD COLUMN IF NOT EXISTS record_hash_bucket INTEGER;
CREATE INDEX IF NOT EXISTS projection_artifact_range_lookup ON lake_admission.projection_artifact_files(namespace,root_location,record_id_min COLLATE "C" DESC) WHERE record_id_min IS NOT NULL;
CREATE INDEX IF NOT EXISTS projection_artifact_hash_range_lookup ON lake_admission.projection_artifact_files(namespace,root_location,record_hash_bucket,record_id_min COLLATE "C" DESC) WHERE record_id_min IS NOT NULL;
INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
 SELECT namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,0,'current'
 FROM lake_admission.projection_artifacts ON CONFLICT(namespace,location) DO NOTHING;
UPDATE lake_admission.projection_artifact_objects o SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity'
 WHERE state='current' AND NOT EXISTS (
  SELECT 1 FROM lake_admission.projection_artifacts a
  WHERE a.namespace=o.namespace AND a.scope=o.scope AND a.location=o.location
 );`

type projectionArtifact = queryspec.ScalarArtifact

func copyProjectionArtifact(artifact *projectionArtifact) *projectionArtifact {
	if artifact == nil {
		return nil
	}
	copy := *artifact
	return &copy
}

type projectionArtifactWork struct {
	Collection jsonprofile.Collection
	Scope      string
	Version    int64
	Attempt    int64
}

type projectionArtifactReclaim struct {
	Scope, Location string
	Attempt         int64
	Native          bool
}

// ProjectionArtifactDeleter removes exactly one immutable artifact location.
// The implementation must make retries idempotent and verify absence before
// returning success. It is deliberately separate from Iceberg retention.
type ProjectionArtifactDeleter interface {
	DeleteProjectionArtifact(context.Context, string) error
}

func validProjectionArtifact(a projectionArtifact, snapshot TableSnapshot) bool {
	return a.ValidFor(snapshot.TableUUID, snapshot.SnapshotID, snapshot.projections)
}

func validProjectionArtifactLocation(location string) bool {
	return queryspec.ValidScalarArtifactLocation(location)
}

func artifactLocation(snapshot TableSnapshot, layoutHash string) (string, error) {
	u, err := url.Parse(snapshot.MetadataLocation)
	if err != nil || u.Scheme != "s3" || u.Host == "" || !strings.HasSuffix(u.Path, ".metadata.json") || len(layoutHash) != 64 {
		return "", ErrEvidence
	}
	nonce := make([]byte, 8)
	if _, err = rand.Read(nonce); err != nil {
		return "", err
	}
	root := path.Dir(path.Dir(u.Path))
	u.Path = path.Join(root, "jsonstorage-projection-artifacts", queryspec.ArtifactVersionFor(snapshot.projections),
		fmt.Sprintf("%d-%s-%s.parquet", snapshot.SnapshotID, layoutHash[:16], hex.EncodeToString(nonce)))
	return u.String(), nil
}

func (a *Admission) requestProjectionArtifact(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope) VALUES($1,$2)
ON CONFLICT(namespace,scope) DO UPDATE SET requested=projection_artifact_work.requested+1,
ready_at=CASE WHEN projection_artifact_work.job_version IS NULL THEN clock_timestamp()+interval '2 seconds'
ELSE LEAST(projection_artifact_work.ready_at,clock_timestamp()) END`, a.namespace, scope)
	return err
}

// Publication/admission lock the collection before notifying projection work.
// Object registration also takes an implicit parent KEY SHARE through its FK;
// taking that after work/query-scope locks creates the reverse dependency.
// Acquire the parent explicitly first for every multi-row build transition.
func (a *Admission) lockProjectionCollection(ctx context.Context, tx *sql.Tx, scope string) error {
	var found string
	return tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&found)
}

// claimProjectionArtifact coalesces write bursts by moving ready_at on every
// publication before a job starts. Active jobs retain their captured generation;
// subsequent publications accumulate behind it without postponing its next turn.
func (a *Admission) claimProjectionArtifact(ctx context.Context) (projectionArtifactWork, bool, error) {
	var w projectionArtifactWork
	err := a.control.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT w.scope FROM lake_admission.projection_artifact_work w
 WHERE w.namespace=$1 AND w.requested>w.completed AND w.ready_at<=statement_timestamp()
 AND w.lease_until<=statement_timestamp() ORDER BY w.ready_at,w.scope LIMIT 1 FOR UPDATE SKIP LOCKED
), claimed AS (
 UPDATE lake_admission.projection_artifact_work w SET attempt=w.attempt+1,
 lease_until=clock_timestamp()+interval '60 seconds' FROM candidate c
 WHERE w.namespace=$1 AND w.scope=c.scope AND w.requested>w.completed
 RETURNING w.scope,COALESCE(w.job_version,w.requested) AS version,w.attempt
), abandoned AS (
 UPDATE lake_admission.projection_artifact_objects o SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity'
 FROM claimed c WHERE o.namespace=$1 AND o.scope=c.scope AND o.state='building' AND o.unit_id<>'' AND o.work_attempt<c.attempt
)
SELECT c.scope,c.version,c.attempt,p.tenant,p.collection FROM claimed c
JOIN lake_admission.collections p ON p.namespace=$1 AND p.scope=c.scope`, a.namespace).
		Scan(&w.Scope, &w.Version, &w.Attempt, &w.Collection.TenantID, &w.Collection.CollectionID)
	if errors.Is(err, sql.ErrNoRows) {
		return w, false, nil
	}
	return w, err == nil, err
}

func projectionArtifactPlan(snapshot TableSnapshot) (projectionArtifact, error) {
	layout := snapshot.projections
	if !validSnapshot(snapshot) {
		return projectionArtifact{}, ErrQueryCut
	}
	if snapshot.SnapshotID == 0 || len(layout) == 0 {
		return projectionArtifact{}, nil
	}
	version := queryspec.ArtifactVersionFor(layout)
	hash := queryspec.ArtifactLayoutHash(version, layout)
	location, err := artifactLocation(snapshot, hash)
	if err != nil {
		return projectionArtifact{}, err
	}
	return projectionArtifact{Version: version, TableUUID: snapshot.TableUUID, SnapshotID: snapshot.SnapshotID, Location: location, LayoutHash: hash}, nil
}

// registerProjectionArtifact records ownership before COPY. A crash can leave
// either no object or a partial/full object at this unique key; both are then
// reclaimable by the next fenced work attempt.
func (a *Admission) registerProjectionArtifact(ctx context.Context, w projectionArtifactWork, artifact projectionArtifact) error {
	if artifact.Version == "" {
		return nil
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockProjectionCollection(ctx, tx, w.Scope); err != nil {
		return err
	}
	var attempt int64
	err = tx.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.projection_artifact_work
WHERE namespace=$1 AND scope=$2 AND lease_until>clock_timestamp() FOR UPDATE`, a.namespace, w.Scope).Scan(&attempt)
	if err != nil || attempt != w.Attempt {
		return errors.Join(ErrConflict, err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects
(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,'building')`, a.namespace, w.Scope, artifact.Location, artifact.Version,
		artifact.TableUUID, artifact.SnapshotID, artifact.LayoutHash, w.Attempt)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// buildProjectionArtifact writes identity, revision-bound proof and native typed
// columns. Array-capable v2 files include nested LIST/STRUCT values, not JSON.
// The writer validates staged identity/uniqueness/evidence before COPY. Query
// guards remain until publication also binds source coverage and immutable reads.
func (s *Store) buildProjectionArtifact(ctx context.Context, c jsonprofile.Collection, snapshot TableSnapshot, artifact projectionArtifact) (projectionArtifact, error) {
	layout := snapshot.projections
	if artifact.Version == "" && (snapshot.SnapshotID == 0 || len(layout) == 0) {
		return artifact, nil
	}
	if !validProjectionArtifact(artifact, snapshot) {
		return artifact, ErrEvidence
	}
	db, err := s.open(ctx)
	if err != nil {
		return artifact, err
	}
	defer db.Close()
	write := writeScalarArtifact
	if artifact.Version == queryspec.TypedArtifactVersion {
		write = writeTypedArtifact
	}
	rows, err := s.writeProjectionObject(ctx, artifact.Location, func(local string) (int64, error) {
		return write(ctx, db, "iceberg_scan(?,snapshot_from_id:=?)", []any{snapshot.MetadataLocation, snapshot.SnapshotID}, local, snapshot.projections, projectionSourceBinding{Collection: c})
	})
	if err != nil {
		return artifact, err
	}
	artifact.RowCount = rows
	return artifact, nil
}

// The same physical writer is used for bucket-backed publication and finite
// local Parquet contract checks. source is compiler-owned SQL, never model input.
func writeScalarArtifact(ctx context.Context, db *sql.DB, source string, args []any, location string, layout []scalarProjection, binding ...projectionSourceBinding) (rows int64, resultErr error) {
	if !queryspec.ValidProjectionLayout(layout) || len(queryspec.ScalarProjectionLayout(layout)) == 0 || location == "" {
		return 0, ErrEvidence
	}
	table, expected, cleanup, err := stageProjectionArtifact(ctx, db, source, args, queryspec.ScalarProjectionLayout(layout), binding...)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, cleanup()) }()
	// Keep record-ID ranges useful to Parquet row-group pruning. This is a local
	// per-unit sort, not a global rewrite or an index for arbitrary field filters.
	statement := "COPY (SELECT " + strings.Join(queryspec.ScalarArtifactColumns(layout), ",") + " FROM " + table + " ORDER BY record_id) TO '" + strings.ReplaceAll(location, "'", "''") + "' (" + projectionParquetOptions + ")"
	if err := db.QueryRowContext(ctx, statement).Scan(&rows); err != nil {
		return 0, err
	}
	if rows != expected {
		return 0, ErrEvidence
	}
	return rows, nil
}

func (a *Admission) finishProjectionArtifact(ctx context.Context, w projectionArtifactWork, artifact projectionArtifact, buildErr error) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	job, err := a.lockProjectionJob(ctx, tx, w)
	if err != nil {
		return err
	}
	if buildErr != nil {
		retry := !errors.Is(buildErr, ErrEvidence) && (errors.Is(buildErr, context.DeadlineExceeded) ||
			errors.Is(buildErr, context.Canceled) || errors.Is(buildErr, schemacatalog.ErrPending) ||
			errors.Is(buildErr, errPreparationUnavailable))
		if artifact.Location != "" {
			state := "reclaim"
			if retry {
				state = "building"
			}
			_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state=$5,ready_at=clock_timestamp(),lease_until='-infinity'
WHERE namespace=$1 AND location=$2 AND scope=$3 AND work_attempt=$4 AND state IN ('building','reclaim')`, a.namespace, artifact.Location, w.Scope, w.Attempt, state)
			if err != nil {
				return errors.Join(buildErr, err)
			}
		}
		// A copy/transport failure may require a fresh output key, but it must
		// not discard inventory progress or recapture an advancing source.
		if errors.Is(buildErr, ErrEvidence) {
			if err = a.clearProjectionJob(ctx, tx, w, job); err != nil {
				return errors.Join(buildErr, err)
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET lease_until='-infinity',
ready_at=CASE WHEN $3 THEN clock_timestamp() ELSE clock_timestamp()+interval '2 seconds' END
WHERE namespace=$1 AND scope=$2`, a.namespace, w.Scope, projectionContinuation(buildErr))
		if err != nil {
			return errors.Join(buildErr, err)
		}
		if err = tx.Commit(); err != nil {
			return errors.Join(buildErr, err)
		}
		return buildErr
	}
	// A retained job proves its exact source even if latest moved. The descriptor
	// remains snapshot-bound; capture ignores it for any other raw snapshot. This
	// keeps sealed output owned/reusable while newer requested work catches up.
	var current TableSnapshot
	if job != nil {
		err = a.checkProjectionJobPin(ctx, tx, w, *job)
		current = job.snapshot()
	} else {
		table, _ := tableName(w.Collection)
		current, err = a.store.load(ctx, table)
	}
	if err != nil || artifact.Version != "" && !validProjectionArtifact(artifact, current) ||
		artifact.Version == "" && current.SnapshotID != 0 && len(current.projections) != 0 {
		if err == nil {
			err = ErrConflict
		}
		if artifact.Location != "" {
			_, retryErr := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity'
WHERE namespace=$1 AND location=$2 AND scope=$3 AND work_attempt=$4 AND state IN ('building','reclaim')`, a.namespace, artifact.Location, w.Scope, w.Attempt)
			if retryErr != nil {
				return errors.Join(err, retryErr)
			}
		}
		_, retryErr := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET lease_until='-infinity',
ready_at=clock_timestamp()+interval '2 seconds' WHERE namespace=$1 AND scope=$2`, a.namespace, w.Scope)
		if retryErr == nil {
			retryErr = tx.Commit()
		}
		return errors.Join(err, retryErr)
	}
	if artifact.Version == "" {
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects o SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity'
WHERE o.namespace=$1 AND o.scope=$2 AND o.state IN ('current','building')`, a.namespace, w.Scope)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifacts WHERE namespace=$1 AND scope=$2`, a.namespace, w.Scope)
	} else {
		res, updateErr := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='current',ready_at='infinity',lease_until='-infinity'
WHERE namespace=$1 AND scope=$2 AND location=$3 AND work_attempt=$4 AND state IN ('building','current')
AND unit_id='' AND version=$5 AND table_uuid=$6 AND snapshot_id=$7 AND layout_hash=$8`, a.namespace, w.Scope, artifact.Location, w.Attempt, artifact.Version, artifact.TableUUID, artifact.SnapshotID, artifact.LayoutHash)
		if updateErr != nil {
			return updateErr
		}
		if n, updateErr := res.RowsAffected(); updateErr != nil || n != 1 {
			return errors.Join(ErrEvidence, updateErr)
		}
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity'
WHERE namespace=$1 AND scope=$2 AND state='current' AND location<>$3`, a.namespace, w.Scope, artifact.Location)
		if err != nil {
			return err
		}
		if err = a.validateProjectionFileCoverage(ctx, tx, w.Scope, artifact); err != nil {
			return err
		}
		if err = a.sealProjectionRecordIdentity(ctx, tx, artifact); err != nil {
			return err
		}
		if err = a.sealProjectionPublication(ctx, tx, w.Scope, artifact); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifacts(namespace,scope,version,table_uuid,snapshot_id,location,layout_hash,row_count,file_count,files_hash)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(namespace,scope) DO UPDATE SET
version=excluded.version,table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,location=excluded.location,
layout_hash=excluded.layout_hash,row_count=excluded.row_count,file_count=excluded.file_count,files_hash=excluded.files_hash,created_at=clock_timestamp()`,
			a.namespace, w.Scope, artifact.Version, artifact.TableUUID, artifact.SnapshotID, artifact.Location, artifact.LayoutHash, artifact.RowCount, artifact.FileCount, artifact.FilesHash)
	}
	if err != nil {
		return err
	}
	if err = a.clearProjectionJob(ctx, tx, w, job); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET completed=$3,lease_until='-infinity',
ready_at=clock_timestamp() WHERE namespace=$1 AND scope=$2`, a.namespace, w.Scope, w.Version)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (a *Admission) ProjectionArtifactStep(ctx context.Context, reader *QueryReader) (worked bool, resultErr error) {
	if reader == nil || !reader.protectCuts || reader.admission != a {
		return false, ErrQueryCut
	}
	// Close must wait for the whole protected build, including direct unit IO;
	// Capture alone only registers its own shorter lifetime.
	if err := reader.lifetime.enter(); err != nil {
		return false, err
	}
	defer reader.lifetime.active.Done()
	w, found, err := a.claimProjectionArtifact(ctx)
	if err != nil || !found {
		return false, err
	}
	build, cancel := context.WithTimeout(ctx, 45*time.Second)
	cut, buildErr := a.openProjectionJob(build, reader, w)
	var artifact projectionArtifact
	if buildErr == nil {
		artifact, buildErr = projectionArtifactPlan(cut.tables[w.Collection.CollectionID])
	}
	if buildErr == nil && artifact.Version != "" {
		var resumed bool
		artifact, resumed, buildErr = a.resumeProjectionArtifact(build, w, artifact)
		if buildErr == nil && !resumed {
			buildErr = a.registerProjectionArtifact(build, w, artifact)
		}
	}
	if buildErr == nil {
		if artifact.Version != "" {
			var use string
			use, buildErr = reader.beginCutExecution(build, cut)
			if buildErr == nil {
				artifact, buildErr = a.buildProjectionFiles(build, reader, cut, w, artifact)
				buildErr = errors.Join(buildErr, reader.finishCutExecution(cut, use))
			}
		}
	}
	cancel()
	finish, cancelFinish := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelFinish()
	return true, a.finishProjectionArtifact(finish, w, artifact, buildErr)
}

// Share the same exclusion in discovery and the locked claim. An idle saved
// cursor without a location can adopt any root for its physical snapshot,
// never another snapshot of the same table. Missing or inconsistent identity
// fails closed. Active uses keep their original protection even past expiry.
// Child files are independently excluded through projection_artifact_files.
const projectionReclaimPinGuard = `
AND NOT EXISTS (
 SELECT 1 FROM lake_admission.query_pins p
 WHERE p.namespace=o.namespace AND p.scope=o.scope
 AND (p.snapshot IS NULL OR p.artifact_location IS NULL OR p.artifact_location=o.location)
 AND (EXISTS (SELECT 1 FROM lake_admission.query_uses u
              WHERE u.namespace=p.namespace AND u.scope=p.scope AND u.token=p.token)
      OR (p.until_at>clock_timestamp() AND NOT COALESCE(
          p.artifact_location IS NULL AND p.cursor_snapshot_id>0
          AND p.snapshot->'snapshot_id'=to_jsonb(p.cursor_snapshot_id)
          AND p.snapshot->>'table_uuid'=o.table_uuid
          AND p.cursor_snapshot_id<>o.snapshot_id, false)))
)`

// claimProjectionArtifactReclaim serializes with capture and execution through query_scopes.
func (a *Admission) claimProjectionArtifactReclaim(ctx context.Context, canRetireNative bool) (projectionArtifactReclaim, bool, error) {
	var out projectionArtifactReclaim
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, false, err
	}
	defer tx.Rollback()
	var c jsonprofile.Collection
	err = tx.QueryRowContext(ctx, `SELECT o.scope,c.tenant,c.collection FROM lake_admission.projection_artifact_objects o
JOIN lake_admission.collections c USING(namespace,scope)
WHERE o.namespace=$1 AND o.state IN ('reclaim','deleting') AND o.ready_at<=statement_timestamp() AND o.lease_until<=statement_timestamp()
AND ($2 OR o.native_binding IS NULL)
AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifacts a WHERE a.namespace=o.namespace AND a.location=o.location)
AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f WHERE f.namespace=o.namespace AND f.location=o.location)
`+projectionReclaimPinGuard+`
ORDER BY o.ready_at,o.scope,o.location LIMIT 1`, a.namespace, canRetireNative).Scan(&out.Scope, &c.TenantID, &c.CollectionID)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if _, _, err = a.lockQueryScope(ctx, tx, c); err != nil {
		return out, false, err
	}
	if err = a.pruneQueryPins(ctx, tx, out.Scope); err != nil {
		return out, false, err
	}
	err = tx.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT o.location FROM lake_admission.projection_artifact_objects o
 WHERE o.namespace=$1 AND o.scope=$2 AND o.state IN ('reclaim','deleting')
 AND ($3 OR o.native_binding IS NULL)
 AND o.ready_at<=statement_timestamp() AND o.lease_until<=statement_timestamp()
 AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifacts a WHERE a.namespace=o.namespace AND a.location=o.location)
 AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f WHERE f.namespace=o.namespace AND f.location=o.location)
 `+projectionReclaimPinGuard+`
 ORDER BY o.ready_at,o.location LIMIT 1 FOR UPDATE SKIP LOCKED
), claimed AS (
 UPDATE lake_admission.projection_artifact_objects o SET state='deleting',attempt=o.attempt+1,
 lease_until=clock_timestamp()+interval '60 seconds' FROM candidate c
 WHERE o.namespace=$1 AND o.location=c.location RETURNING o.location,o.attempt,o.native_binding IS NOT NULL AS native
)
SELECT location,attempt,native FROM claimed`, a.namespace, out.Scope, canRetireNative).Scan(&out.Location, &out.Attempt, &out.Native)
	if errors.Is(err, sql.ErrNoRows) {
		if err = tx.Commit(); err != nil {
			return out, false, err
		}
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if err = tx.Commit(); err != nil {
		return out, false, err
	}
	return out, true, nil
}

func (a *Admission) finishProjectionArtifactReclaim(ctx context.Context, r projectionArtifactReclaim, deleteErr error) error {
	if r.Location == "" || r.Attempt <= 0 {
		return ErrEvidence
	}
	if deleteErr != nil {
		_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects
SET state='reclaim',ready_at=clock_timestamp()+interval '2 seconds',lease_until='-infinity'
WHERE namespace=$1 AND location=$2 AND state='deleting' AND attempt=$3`, a.namespace, r.Location, r.Attempt)
		return errors.Join(deleteErr, err)
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var location string
	if err = tx.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2 AND state='deleting' AND attempt=$3 AND (native_binding IS NULL OR (native_binding->>'retired'='true' AND native_binding->>'metadata_owned'='true')) FOR UPDATE`, a.namespace, r.Location, r.Attempt).Scan(&location); err != nil {
		return errors.Join(ErrConflict, err)
	}
	// Delete ownership links only after physical root deletion succeeded. Pins
	// already excluded this root during claim; no new reader can capture it.
	// A large retired manifest drains in pages, never an unbounded FK cascade.
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 AND ordinal IN (SELECT ordinal FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 ORDER BY ordinal LIMIT 128)`, a.namespace, r.Location); err != nil {
		return err
	}
	var remaining bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2)`, a.namespace, r.Location).Scan(&remaining); err != nil {
		return err
	}
	if remaining {
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',lease_until='-infinity',ready_at=clock_timestamp() WHERE namespace=$1 AND location=$2`, a.namespace, r.Location); err != nil {
			return err
		}
		return tx.Commit()
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifact_objects o
WHERE o.namespace=$1 AND o.location=$2 AND o.state='deleting' AND o.attempt=$3
AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifacts a WHERE a.namespace=o.namespace AND a.location=o.location)
AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f WHERE f.namespace=o.namespace AND f.location=o.location)`, a.namespace, r.Location, r.Attempt)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrConflict, err)
	}
	return tx.Commit()
}

func (a *Admission) ProjectionArtifactReclamationStep(ctx context.Context, deleter ProjectionArtifactDeleter) (bool, error) {
	if deleter == nil {
		return false, ErrEvidence
	}
	retirer, canRetireNative := deleter.(interface {
		retireProjectionRegistration(context.Context, projectionArtifactReclaim) error
	})
	// Mixed execution profiles share the queue. A plain cleaner cannot retire
	// native catalog registrations; leave those jobs for a qualified worker
	// without consuming leases, incrementing attempts or starving plain work.
	r, found, err := a.claimProjectionArtifactReclaim(ctx, canRetireNative)
	if err != nil || !found {
		return false, err
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	var deleteErr error
	if r.Native {
		if !canRetireNative {
			deleteErr = ErrEvidence // An old/unconfigured cleaner must not delete shared native data.
		} else {
			deleteErr = retirer.retireProjectionRegistration(work, r)
		}
	}
	if deleteErr == nil {
		deleteErr = deleter.DeleteProjectionArtifact(work, r.Location)
	}
	cancel()
	finish, cancelFinish := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFinish()
	return true, a.finishProjectionArtifactReclaim(finish, r, deleteErr)
}

func (a *Admission) RunProjectionArtifactReclamation(ctx context.Context, deleter ProjectionArtifactDeleter, poll time.Duration, observe func(error)) error {
	if deleter == nil || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		worked, err := a.ProjectionArtifactReclamationStep(ctx, deleter)
		if err != nil && observe != nil {
			observe(err)
		}
		if err == nil && worked {
			continue
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (a *Admission) RunProjectionArtifacts(ctx context.Context, reader *QueryReader, poll time.Duration, observe func(error)) error {
	if reader == nil || !reader.protectCuts || reader.admission != a || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		worked, err := a.ProjectionArtifactStep(ctx, reader)
		// A persisted bounded checkpoint is useful work, not a failed attempt.
		// Reclaim through the ready queue so older collections run first. Actual
		// IO/commit/cleanup failures still use the retry delay and observer.
		if worked && projectionContinuation(err) {
			continue
		}
		if err != nil && observe != nil {
			observe(err)
		}
		if err == nil && worked {
			continue
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Wrappers may add stage context, but a joined real failure must not be mistaken
// for successful continuation just because one branch contains ErrPending.
func projectionContinuation(err error) bool {
	if err == schemacatalog.ErrPending {
		return true
	}
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !projectionContinuation(child) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return projectionContinuation(e.Unwrap())
	default:
		return false
	}
}
