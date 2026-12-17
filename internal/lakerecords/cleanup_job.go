package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// One slot per collection. Expired jobs retain their payload candidates until
// exact-version deletion settles; they cannot be overwritten before settlement.
// Metadata-only expiration alone permits publication again, NOT deletion:
// physical reclamation additionally requires the pre-expiration object binding.
const cleanupDDL = `CREATE TABLE IF NOT EXISTS lake_admission.cleanup_jobs (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 state TEXT NOT NULL,
 frozen BYTEA NOT NULL CHECK(octet_length(frozen)<=4194304),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='lake_admission.cleanup_jobs'::regclass AND conname='cleanup_jobs_state_v2_check') THEN
  ALTER TABLE lake_admission.cleanup_jobs DROP CONSTRAINT IF EXISTS cleanup_jobs_state_check;
  ALTER TABLE lake_admission.cleanup_jobs ADD CONSTRAINT cleanup_jobs_state_v2_check CHECK(state IN ('prepared','expiring','expired','retained','deleting','settled','cancelled'));
 END IF;
END $$;
ALTER TABLE lake_admission.cleanup_jobs ADD COLUMN IF NOT EXISTS objects_ready BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE lake_admission.cleanup_jobs ADD COLUMN IF NOT EXISTS objects_required BOOLEAN NOT NULL DEFAULT false;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.cleanup_jobs'::regclass AND attname='deleted_objects' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.cleanup_jobs ADD COLUMN deleted_objects INTEGER NOT NULL DEFAULT 0 CHECK(deleted_objects BETWEEN 0 AND 256);
  UPDATE lake_admission.cleanup_jobs SET deleted_objects=COALESCE(jsonb_array_length(NULLIF(convert_from(frozen,'UTF8')::jsonb->'Objects'->'Objects','null'::jsonb)),0) WHERE state='settled';
 END IF;
END $$;
ALTER TABLE lake_admission.cleanup_jobs ADD COLUMN IF NOT EXISTS automatic BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE lake_admission.collections ADD COLUMN IF NOT EXISTS cleanup_batch BIGINT NOT NULL DEFAULT 9;
ALTER TABLE lake_admission.collections ADD COLUMN IF NOT EXISTS cleanup_after TIMESTAMPTZ NOT NULL DEFAULT '-infinity';
CREATE INDEX IF NOT EXISTS lake_cleanup_due ON lake_admission.collections(namespace,cleanup_after,scope)
 WHERE next_batch>=cleanup_batch AND active_batch IS NULL AND retention_generation IS NULL;
CREATE INDEX IF NOT EXISTS lake_cleanup_auto ON lake_admission.cleanup_jobs(namespace,scope)
 WHERE automatic AND state!='settled';
DROP INDEX IF EXISTS lake_admission.lake_cleanup_objects;
CREATE INDEX IF NOT EXISTS lake_cleanup_object_work ON lake_admission.cleanup_jobs(namespace,scope) WHERE (objects_required AND NOT objects_ready AND state='prepared') OR (objects_ready AND state IN ('retained','deleting'));
CREATE INDEX IF NOT EXISTS lake_cleanup_pending ON lake_admission.cleanup_jobs(namespace,scope) WHERE state IN ('prepared','expiring','expired');
CREATE TABLE IF NOT EXISTS lake_admission.cleanup_plans (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 cursor INTEGER NOT NULL CHECK(cursor>=0), active BOOLEAN NOT NULL,
 frozen BYTEA NOT NULL CHECK(octet_length(frozen)<=4194304),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS lake_cleanup_plan_pending ON lake_admission.cleanup_plans(namespace,scope) WHERE active;
CREATE TABLE IF NOT EXISTS lake_admission.cleanup_candidates (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 path_hash TEXT NOT NULL CHECK(length(path_hash)=64),
 path TEXT NOT NULL CHECK(octet_length(path)<=4096),
 PRIMARY KEY(namespace,scope,generation,path_hash),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.cleanup_manifests (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 candidate BOOLEAN NOT NULL, path_hash TEXT NOT NULL CHECK(length(path_hash)=64),
 path TEXT NOT NULL CHECK(octet_length(path)<=4096), bytes BIGINT NOT NULL CHECK(bytes>0),
 PRIMARY KEY(namespace,scope,generation,candidate,path_hash),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);`

type CleanupJob struct {
	Collection       jsonprofile.Collection
	PhysicalTable    string `json:",omitempty"` // Internal derived-table cleanup; ordinary collection jobs leave this empty.
	Selection        RetentionSelection
	Protected        []TableSnapshot
	State            string
	Objects          *CleanupObjectBinding `json:",omitempty"`
	RequireObjects   bool                  `json:",omitempty"`
	CompletedObjects int                   `json:"-"` // Mutable progress, never part of frozen authority.
}

// VersionedObjects requests automatic identity binding before any expiration.
// It requires a separately configured version-enabled store, not a bucket change.
type CleanupOptions struct{ VersionedObjects bool }

// CleanupMetadataExecutor must only expire the frozen snapshot IDs and verify
// the exact durable marker. It must finish/reap local IO before returning. It
// must never dispatch object deletes, including post-commit library cleanup.
type CleanupMetadataExecutor interface {
	ExpireMetadata(context.Context, CleanupJob) (TableSnapshot, error)
}

func sortedExpiry(ids []int64) ([]int64, error) {
	if len(ids) == 0 || len(ids) > 16 {
		return nil, ErrEvidence
	}
	out := slices.Clone(ids)
	slices.Sort(out)
	for i, id := range out {
		if id <= 0 || i > 0 && out[i-1] == id {
			return nil, ErrEvidence
		}
	}
	return out, nil
}

type cleanupScanner interface{ Scan(...any) error }

func decodeCleanup(row cleanupScanner) (CleanupJob, error) {
	var j CleanupJob
	var raw []byte
	var state string
	var generation int64
	var completed int
	if err := row.Scan(&generation, &state, &raw, &completed); err != nil {
		return j, err
	}
	if len(raw) > 4<<20 || json.Unmarshal(raw, &j) != nil || j.PhysicalTable != "" || j.Collection.Validate() != nil || j.State != "" || generation != j.Selection.Generation || !validSnapshot(j.Selection.Base) || j.Selection.Base.SnapshotID <= 0 || j.Selection.Digest != retentionDigest(j.Selection, j.Protected) {
		return CleanupJob{}, ErrEvidence
	}
	if state != "prepared" && state != "expiring" && state != "expired" && state != "retained" && state != "cancelled" && state != "deleting" && state != "settled" {
		return CleanupJob{}, ErrEvidence
	}
	if !validReachability(j.Selection) {
		return CleanupJob{}, ErrEvidence
	}
	if j.Objects != nil && !validCleanupBinding(j, *j.Objects) || (state == "deleting" || state == "settled") && j.Objects == nil {
		return CleanupJob{}, ErrEvidence
	}
	if j.RequireObjects && j.Objects == nil && state != "prepared" && state != "cancelled" {
		return CleanupJob{}, ErrEvidence
	}
	if completed < 0 || completed > len(j.Selection.CandidateFiles) || completed > 0 && (j.Objects == nil || state != "deleting" && state != "settled") || state == "settled" && completed != len(j.Objects.Objects) {
		return CleanupJob{}, ErrEvidence
	}
	j.CompletedObjects = completed
	j.State = state
	return j, nil
}

func (a *Admission) cleanupLocked(ctx context.Context, tx *sql.Tx, r RetentionReservation) (CleanupJob, error) {
	if r.namespace != a.namespace || !r.ProtectMutations || r.Generation <= 0 || r.Collection.Validate() != nil {
		return CleanupJob{}, ErrEvidence
	}
	g, err := a.lockMutationRetention(ctx, tx, r.Collection)
	if err != nil {
		return CleanupJob{}, err
	}
	if !g.Valid || g.Int64 != r.Generation {
		return CleanupJob{}, ErrConflict
	}
	wire, _ := json.Marshal(r.Protected)
	var match bool
	if err = tx.QueryRowContext(ctx, `SELECT reserved AND generation=$3 AND protect_mutations AND protected=$4::jsonb FROM lake_admission.query_scopes WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(r.Collection), r.Generation, string(wire)).Scan(&match); err != nil || !match {
		return CleanupJob{}, errors.Join(ErrConflict, err)
	}
	j, err := decodeCleanup(tx.QueryRowContext(ctx, `SELECT generation,state,frozen,deleted_objects FROM lake_admission.cleanup_jobs WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(r.Collection)))
	if err == nil && j.Collection == r.Collection && (j.State == "cancelled" || j.State == "settled") && j.Selection.Generation < r.Generation {
		return CleanupJob{}, sql.ErrNoRows
	}
	if err == nil && (j.Collection != r.Collection || j.Selection.Generation != r.Generation || !reflect.DeepEqual(j.Protected, r.Protected)) {
		return CleanupJob{}, ErrConflict
	}
	return j, err
}

// PrepareCleanup computes its own selection. Callers cannot promote an edited
// dry-run into authority. A lost successful SQL reply reconstructs the same job
// without reading/reselecting a changed catalog. The inspection use spans persist.
func (a *Admission) PrepareCleanup(ctx context.Context, r RetentionReservation, load LoadTableSnapshot, expire []int64, options ...CleanupOptions) (CleanupJob, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		j, ready, err := a.CleanupPlanStep(ctx, r, load, expire, options...)
		if err != nil || ready {
			return j, err
		}
	}
}

// CleanupJob returns the persisted job, including an expired job after its gate
// has been released. This is status/recovery evidence, not an execution capability.
func (a *Admission) CleanupJob(ctx context.Context, c jsonprofile.Collection) (CleanupJob, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if c.Validate() != nil {
		return CleanupJob{}, ErrEvidence
	}
	j, err := decodeCleanup(a.control.QueryRowContext(ctx, `SELECT generation,state,frozen,deleted_objects FROM lake_admission.cleanup_jobs WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)))
	if errors.Is(err, sql.ErrNoRows) {
		return CleanupJob{}, ErrNotFound
	}
	if err == nil && j.Collection != c {
		return CleanupJob{}, ErrEvidence
	}
	return j, err
}

// CancelCleanup is only legal before ANY expiration dispatch. Unknown outcomes
// cannot be cancelled. Keep a terminal row so delayed preparation cannot revive it.
func (a *Admission) CancelCleanup(ctx context.Context, r RetentionReservation) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	j, err := a.cleanupLocked(ctx, tx, r)
	planning := errors.Is(err, sql.ErrNoRows)
	if err != nil && !planning {
		return err
	}
	if !planning && j.State != "prepared" && j.State != "cancelled" {
		return ErrConflict
	}
	var active bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.mutation_uses WHERE namespace=$1 AND scope=$2)`, a.namespace, scopeKey(r.Collection)).Scan(&active); err != nil {
		return err
	}
	if active {
		return ErrBackpressure
	}
	if planning {
		if _, e := tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_candidates WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation); e != nil {
			return e
		}
		if _, e := tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_manifests WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation); e != nil {
			return e
		}
		res, e := tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_plans SET active=false,frozen=$4,cursor=0 WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation, []byte(`{}`))
		if e != nil {
			return e
		}
		if n, e := res.RowsAffected(); e != nil || n != 1 {
			return errors.Join(ErrConflict, e)
		}
		return tx.Commit()
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET state='cancelled' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection))
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ExpireCleanup resumes the persisted selection, never a caller-supplied file
// list. Unknown commit/verification outcomes remain expiring and block release.
// Concurrent attempts retain individual uses even if another finishes the job.
func (a *Admission) ExpireCleanup(ctx context.Context, r RetentionReservation, executor CleanupMetadataExecutor) (out CleanupJob, result error) {
	if executor == nil {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	j, err := a.cleanupLocked(ctx, tx, r)
	if err != nil {
		return out, err
	}
	if j.State == "expired" {
		return j, nil
	}
	if j.State != "prepared" && j.State != "expiring" {
		return out, ErrConflict
	}
	if j.RequireObjects && j.Objects == nil {
		return out, ErrBackpressure
	}
	token, err := a.registerMutationUse(ctx, tx, scopeKey(r.Collection), "maintenance", r.Generation)
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
		result = errors.Join(result, a.finishMutationUse(scopeKey(r.Collection), token))
		if result != nil {
			out = CleanupJob{}
		}
	}()
	if err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET state='expiring' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection)); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	j.State = "expiring"
	after, err := executor.ExpireMetadata(ctx, j)
	if err != nil {
		return out, err
	}
	if !validSnapshot(after) || after.TableUUID != j.Selection.Base.TableUUID || after.SnapshotID != j.Selection.Base.SnapshotID || after.MetadataLocation == j.Selection.Base.MetadataLocation {
		return out, ErrEvidence
	}
	// The concrete executor verifies exact removed/retained snapshot sets and
	// the marker by a fresh catalog load, not just an HTTP success code.
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	current, err := a.cleanupLocked(ctx, tx, r)
	if err != nil {
		return out, err
	}
	if current.Selection.Digest != j.Selection.Digest || current.State != "expiring" && current.State != "expired" {
		return out, ErrConflict
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET state='expired' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection))
	if err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	j.State = "expired"
	return j, nil
}

// RunCleanupMetadata automatically resumes requested durable jobs and releases
// the metadata-only pause after confirmed completion and attempt quiescence.
// It does not discover jobs, delete files or discard the saved candidates.
// One indexed collection per turn and a wrapping cursor prevent a failing early
// collection from starving later ones. Observe must return promptly.
func (a *Admission) RunCleanupMetadata(ctx context.Context, executor CleanupMetadataExecutor, interval time.Duration, observe func(error)) error {
	if executor == nil || interval < time.Millisecond || interval > time.Minute {
		return ErrEvidence
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var scope string
		var generation int64
		var state string
		var raw []byte
		var completed int
		pollCtx, pollCancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.control.QueryRowContext(pollCtx, `SELECT j.scope,j.generation,j.state,j.frozen,j.deleted_objects FROM lake_admission.cleanup_jobs j JOIN lake_admission.query_scopes q ON q.namespace=j.namespace AND q.scope=j.scope AND q.generation=j.generation AND q.reserved AND q.protect_mutations WHERE j.namespace=$1 AND j.scope>$2 AND j.state IN ('prepared','expiring','expired') AND (NOT j.objects_required OR j.objects_ready) ORDER BY j.scope LIMIT 1`, a.namespace, cursor).Scan(&scope, &generation, &state, &raw, &completed)
		pollCancel()
		if errors.Is(err, sql.ErrNoRows) {
			cursor = ""
			err = nil
		} else if err == nil {
			cursor = scope
			j, e := decodeCleanup(cleanupValues{generation, state, raw, completed})
			err = e
			if err == nil && scopeKey(j.Collection) != scope {
				err = ErrEvidence
			}
			if err == nil {
				r := RetentionReservation{Collection: j.Collection, Generation: generation, Protected: j.Protected, ProtectMutations: true, namespace: a.namespace}
				if _, err = a.ExpireCleanup(ctx, r, executor); err == nil {
					err = a.ReleaseRetention(ctx, r)
				}
			}
		}
		if err != nil && observe != nil {
			observe(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type cleanupValues struct {
	generation int64
	state      string
	raw        []byte
	completed  int
}

func (v cleanupValues) Scan(dest ...any) error {
	*dest[0].(*int64) = v.generation
	*dest[1].(*string) = v.state
	*dest[2].(*[]byte) = v.raw
	*dest[3].(*int) = v.completed
	return nil
}
