package schemapg

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"jsonstorage/internal/backgroundwork"
)

const backgroundWorkDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.background_jobs (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, job_id TEXT NOT NULL,
 kind TEXT NOT NULL, handler_version BIGINT NOT NULL, target TEXT NOT NULL,
 policy_revision TEXT NOT NULL, spec JSONB NOT NULL, priority INTEGER NOT NULL,
 state TEXT NOT NULL, attempt BIGINT NOT NULL DEFAULT 0, retries INTEGER NOT NULL DEFAULT 0,
 not_before TIMESTAMPTZ NOT NULL, lease_token TEXT NOT NULL DEFAULT '',
 lease_until TIMESTAMPTZ, checkpoint_ref TEXT NOT NULL DEFAULT '',
 result_refs JSONB NOT NULL DEFAULT '[]'::jsonb, usage JSONB NOT NULL DEFAULT '{}'::jsonb,
	last_error TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	model_calls_started BIGINT NOT NULL DEFAULT 0,
	model_input_units_started BIGINT NOT NULL DEFAULT 0,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(namespace,tenant,job_id),
 CHECK(state IN ('pending','leased','retry','checkpoint','completed','failed','canceled')),
 CHECK(attempt>=0 AND retries>=0), CHECK(priority>=-1024 AND priority<=1024),
 CHECK(octet_length(spec::text)<=131072), CHECK(octet_length(last_error)<=512)
);
CREATE INDEX IF NOT EXISTS background_jobs_claim
 ON json_schema.background_jobs(namespace,state,not_before,priority DESC,updated_at);
CREATE INDEX IF NOT EXISTS background_jobs_supersede
 ON json_schema.background_jobs(namespace,tenant,kind,handler_version,target,policy_revision,state);
ALTER TABLE json_schema.background_jobs ADD COLUMN IF NOT EXISTS scheduling_group TEXT NOT NULL DEFAULT '';
ALTER TABLE json_schema.background_jobs ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE json_schema.background_jobs ADD COLUMN IF NOT EXISTS model_calls_started BIGINT NOT NULL DEFAULT 0;
ALTER TABLE json_schema.background_jobs ADD COLUMN IF NOT EXISTS model_input_units_started BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS background_jobs_related ON json_schema.background_jobs
 (namespace,tenant,kind,handler_version,scheduling_group,policy_revision,priority DESC,not_before,updated_at,job_id)
 WHERE state IN ('pending','retry','checkpoint','leased');
CREATE TABLE IF NOT EXISTS json_schema.background_group_turns (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, kind TEXT NOT NULL,
 scheduling_group TEXT NOT NULL, last_claimed TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(namespace,tenant,kind,scheduling_group)
);
CREATE INDEX IF NOT EXISTS background_kind_turn
 ON json_schema.background_group_turns(namespace,tenant,kind,last_claimed DESC);
CREATE TABLE IF NOT EXISTS json_schema.background_kind_service (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, kind TEXT NOT NULL,
 service_ns NUMERIC NOT NULL DEFAULT 0 CHECK(service_ns>=0),
 PRIMARY KEY(namespace,tenant,kind)
);
`

func workLeaseToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func (r *Repository) Enqueue(ctx context.Context, spec backgroundwork.JobSpec, priority int, notBefore time.Time) (backgroundwork.EnqueueResult, error) {
	var out backgroundwork.EnqueueResult
	jobID, err := spec.ID()
	if err != nil || priority < -1024 || priority > 1024 || notBefore.IsZero() {
		return out, backgroundwork.ErrInvalidSpec
	}
	raw, err := json.Marshal(spec)
	if err != nil || len(raw) > 128<<10 {
		return out, backgroundwork.ErrInvalidSpec
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	out, err = r.enqueueTx(ctx, tx, spec, jobID, raw, priority, notBefore)
	if err != nil {
		return backgroundwork.EnqueueResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return backgroundwork.EnqueueResult{}, err
	}
	return out, nil
}

func (r *Repository) enqueueTx(ctx context.Context, tx *sql.Tx, spec backgroundwork.JobSpec, jobID string, raw []byte, priority int, notBefore time.Time) (backgroundwork.EnqueueResult, error) {
	var out backgroundwork.EnqueueResult
	// New stages join at the tenant's current service floor instead of banking
	// an unbounded backlog of free turns against long-running stages.
	if _, err := tx.ExecContext(ctx, `INSERT INTO json_schema.background_kind_service(namespace,tenant,kind,service_ns)
SELECT $1,$2,$3,COALESCE(min(k.service_ns),0) FROM json_schema.background_kind_service k WHERE k.namespace=$1 AND k.tenant=$2
AND EXISTS(SELECT 1 FROM json_schema.background_jobs j WHERE j.namespace=k.namespace AND j.tenant=k.tenant AND j.kind=k.kind
 AND j.state IN ('pending','retry','checkpoint','leased') AND j.not_before<=now())
ON CONFLICT(namespace,tenant,kind) DO UPDATE SET service_ns=GREATEST(background_kind_service.service_ns,excluded.service_ns)
WHERE NOT EXISTS(SELECT 1 FROM json_schema.background_jobs j WHERE j.namespace=$1 AND j.tenant=$2 AND j.kind=$3
 AND j.state IN ('pending','retry','checkpoint','leased') AND j.not_before<=now())`, r.namespace, spec.Tenant, spec.Kind); err != nil {
		return out, err
	}
	// Join the active group service floor, not wall-clock arrival time. A late
	// collection must not wait for every earlier collection to catch up to its
	// arrival timestamp. Existing groups keep their turn; FIFO breaks floor ties
	// so a stream of new groups cannot jump ahead of already-ready work.
	if _, err := tx.ExecContext(ctx, `INSERT INTO json_schema.background_group_turns(namespace,tenant,kind,scheduling_group,last_claimed)
SELECT $1,$2,$3,$4,COALESCE((SELECT min(g.last_claimed)
FROM json_schema.background_group_turns g WHERE g.namespace=$1 AND g.tenant=$2 AND g.kind=$3
AND EXISTS(SELECT 1 FROM json_schema.background_jobs j WHERE j.namespace=g.namespace AND j.tenant=g.tenant AND j.kind=g.kind
 AND j.scheduling_group=g.scheduling_group AND j.state IN ('pending','retry','checkpoint','leased') AND j.not_before<=now())),now())
WHERE NOT EXISTS(SELECT 1 FROM json_schema.background_group_turns existing
 WHERE existing.namespace=$1 AND existing.tenant=$2 AND existing.kind=$3 AND existing.scheduling_group=$4)
ON CONFLICT(namespace,tenant,kind,scheduling_group) DO NOTHING`, r.namespace, spec.Tenant, spec.Kind, spec.SchedulingGroup); err != nil {
		return out, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE json_schema.background_jobs
SET state='canceled',last_error=CASE WHEN state='leased'
 THEN 'superseded after claim by newer input revisions'
 ELSE 'superseded before claim by newer input revisions' END,
 lease_token='',lease_until=NULL,updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND kind=$3 AND handler_version=$4
 AND target=$5 AND policy_revision=$6 AND job_id<>$7
 AND state IN ('pending','leased','retry','checkpoint')`,
		r.namespace, spec.Tenant, spec.Kind, spec.HandlerVersion, spec.Target, spec.PolicyRevision, jobID)
	if err != nil {
		return out, err
	}
	out.Superseded, _ = result.RowsAffected()
	result, err = tx.ExecContext(ctx, `WITH raised AS (
 UPDATE json_schema.background_jobs SET priority=$9,spec=$8,scheduling_group=$11,updated_at=now()
 WHERE namespace=$1 AND tenant=$2 AND job_id=$3 AND priority<$9
 AND state IN ('pending','retry','checkpoint') RETURNING job_id
)
INSERT INTO json_schema.background_jobs
(namespace,tenant,job_id,kind,handler_version,target,policy_revision,spec,priority,state,not_before,scheduling_group)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,'pending',$10,$11)
ON CONFLICT(namespace,tenant,job_id) DO NOTHING`,
		r.namespace, spec.Tenant, jobID, spec.Kind, spec.HandlerVersion, spec.Target, spec.PolicyRevision, raw, priority, notBefore, spec.SchedulingGroup)
	if err != nil {
		return out, err
	}
	created, _ := result.RowsAffected()
	out.JobID, out.Created = jobID, created == 1
	return out, nil
}

// Materialize the bounded namespace's active groups and tenant heads once. Without this fence,
// PostgreSQL may inline DISTINCT ON beneath a nested loop and recompute the
// entire eligible queue for every outer job (observed 248 times per claim).
// Fair turns across kinds and host-owned groups prevent fan-out monopolizing a
// tenant. Kinds share measured handler time, not equal numbers of unequal-cost
// jobs. Priority is local to a group. New groups join the active service floor;
// FIFO breaks equal-turn ties so arrivals cannot starve already-ready groups.
// Turns are persisted in the claim transaction, across restarts and runners.
// One scheduling group remains serial, but independent collection groups may
// use added worker capacity for the same tenant.
const backgroundClaimSQL = `WITH active_groups AS MATERIALIZED (
 SELECT DISTINCT tenant,kind,scheduling_group FROM json_schema.background_jobs
 WHERE namespace=$1 AND state='leased' AND lease_until>now()
), active_tenant_counts AS MATERIALIZED (
 SELECT tenant,count(*) AS active_count FROM active_groups GROUP BY tenant
), group_heads AS MATERIALIZED (
 SELECT DISTINCT ON (tenant,kind,scheduling_group) tenant,kind,scheduling_group,job_id,priority,not_before,updated_at
 FROM json_schema.background_jobs
 WHERE namespace=$1 AND not_before<=now()
  AND (state IN ('pending','retry','checkpoint') OR (state='leased' AND lease_until<=now()))
  AND NOT EXISTS (
   SELECT 1 FROM active_groups active WHERE active.tenant=background_jobs.tenant
    AND active.kind=background_jobs.kind AND active.scheduling_group=background_jobs.scheduling_group
  )
 ORDER BY tenant,kind,scheduling_group,priority DESC,not_before,updated_at,job_id
), kind_heads AS MATERIALIZED (
 SELECT DISTINCT ON (h.tenant,h.kind) h.*
 FROM group_heads h LEFT JOIN json_schema.background_group_turns g
 ON g.namespace=$1 AND g.tenant=h.tenant AND g.kind=h.kind AND g.scheduling_group=h.scheduling_group
 ORDER BY h.tenant,h.kind,COALESCE(g.last_claimed,h.not_before),h.not_before,h.priority DESC,h.updated_at,h.job_id
), tenant_heads AS MATERIALIZED (
 SELECT DISTINCT ON (h.tenant) h.tenant,h.job_id,COALESCE(a.active_count,0) AS active_count
 FROM kind_heads h LEFT JOIN json_schema.background_kind_service k
 ON k.namespace=$1 AND k.tenant=h.tenant AND k.kind=h.kind
 LEFT JOIN active_tenant_counts a ON a.tenant=h.tenant
 ORDER BY h.tenant,COALESCE(k.service_ns,0),h.not_before,h.priority DESC,h.updated_at,h.job_id
), selected AS (
 SELECT j.tenant,j.job_id
 FROM json_schema.background_jobs j JOIN tenant_heads h
  ON h.tenant=j.tenant AND h.job_id=j.job_id
 WHERE j.namespace=$1
 ORDER BY h.active_count,j.updated_at,j.tenant,j.job_id
 LIMIT 1 FOR UPDATE OF j SKIP LOCKED
)
UPDATE json_schema.background_jobs j
SET state='leased',attempt=j.attempt+1,lease_token=$2,
 lease_until=now()+($3 * interval '1 millisecond'),updated_at=now()
FROM selected s
WHERE j.namespace=$1 AND j.tenant=s.tenant AND j.job_id=s.job_id
RETURNING j.tenant,j.job_id,j.spec,j.attempt,j.retries,j.checkpoint_ref`

func (r *Repository) Claim(ctx context.Context, lease time.Duration) (backgroundwork.Claim, bool, error) {
	var out backgroundwork.Claim
	if lease < time.Second || lease > 10*time.Minute {
		return out, false, backgroundwork.ErrInvalidClaim
	}
	token, err := workLeaseToken()
	if err != nil {
		return out, false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return out, false, err
	}
	defer tx.Rollback()
	var raw []byte
	var attempt int64
	err = tx.QueryRowContext(ctx, backgroundClaimSQL,
		r.namespace, token, lease.Milliseconds()).Scan(&out.Spec.Tenant, &out.JobID, &raw, &attempt, &out.Retries, &out.CheckpointRef)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if json.Unmarshal(raw, &out.Spec) != nil || attempt < 1 {
		return backgroundwork.Claim{}, false, backgroundwork.ErrInvalidClaim
	}
	out.Attempt, out.LeaseToken = uint64(attempt), token
	if err = out.Validate(); err != nil {
		return backgroundwork.Claim{}, false, err
	}
	// Different group heads can become visible while another runner is claiming.
	// Serialize only the final admission check, not handlers. This transaction
	// lock prevents two stale snapshots admitting the same tenant/group while
	// still allowing independent groups to execute concurrently after commit.
	var admitted bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text)::text,0))`, r.namespace, out.Spec.Tenant).Scan(&admitted); err != nil {
		return backgroundwork.Claim{}, false, err
	}
	if !admitted {
		return backgroundwork.Claim{}, false, nil
	}
	if err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant=$2 AND job_id<>$3 AND kind=$4 AND scheduling_group=$5
AND state='leased' AND lease_until>now())`, r.namespace, out.Spec.Tenant, out.JobID, out.Spec.Kind, out.Spec.SchedulingGroup).Scan(&admitted); err != nil {
		return backgroundwork.Claim{}, false, err
	}
	if !admitted {
		return backgroundwork.Claim{}, false, nil
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.background_group_turns
(namespace,tenant,kind,scheduling_group,last_claimed) VALUES($1,$2,$3,$4,clock_timestamp())
ON CONFLICT(namespace,tenant,kind,scheduling_group) DO UPDATE SET last_claimed=excluded.last_claimed`,
		r.namespace, out.Spec.Tenant, out.Spec.Kind, out.Spec.SchedulingGroup); err != nil {
		return backgroundwork.Claim{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return backgroundwork.Claim{}, false, err
	}
	return out, true, nil
}

func (r *Repository) workTransition(ctx context.Context, claim backgroundwork.Claim, charge time.Duration, set string, args ...any) error {
	if err := claim.Validate(); err != nil {
		return err
	}
	values := []any{r.namespace, claim.Spec.Tenant, claim.JobID, int64(claim.Attempt), claim.LeaseToken}
	values = append(values, args...)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// A zero-cost/released step still consumes a turn; it cannot spin ahead of
	// all useful work. Handlers' measured usage is supplied by Runner, not callers.
	if charge < time.Millisecond {
		charge = time.Millisecond
	}
	weight := claim.Spec.ServiceWeight
	if weight == 0 {
		weight = 1
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.background_kind_service(namespace,tenant,kind,service_ns)
VALUES($1,$2,$3,$4) ON CONFLICT(namespace,tenant,kind) DO UPDATE SET service_ns=background_kind_service.service_ns+excluded.service_ns`, r.namespace, claim.Spec.Tenant, claim.Spec.Kind, charge.Nanoseconds()/int64(weight)); err != nil {
		return err
	}
	// Match enqueue's service-row -> job-row lock order. A stale completion
	// rolls back the provisional charge as well as the state transition.
	result, err := tx.ExecContext(ctx, `UPDATE json_schema.background_jobs SET `+set+`
 WHERE namespace=$1 AND tenant=$2 AND job_id=$3 AND state='leased'
 AND attempt=$4 AND lease_token=$5 AND lease_until>now()`, values...)
	if err != nil {
		return err
	}
	changed, _ := result.RowsAffected()
	if changed != 1 {
		return backgroundwork.ErrStaleClaim
	}
	return tx.Commit()
}

func workJSON(value any, limit int) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > limit {
		return nil, backgroundwork.ErrInvalidResult
	}
	return raw, nil
}

func (r *Repository) Complete(ctx context.Context, claim backgroundwork.Claim, result backgroundwork.StepResult, usage backgroundwork.Usage) error {
	if result.Outcome != backgroundwork.OutcomeComplete || result.Validate() != nil || usage.Validate() != nil {
		return backgroundwork.ErrInvalidResult
	}
	refs, err := workJSON(result.ResultRefs, 16<<10)
	if err != nil {
		return err
	}
	used, err := workJSON(usage, 8<<10)
	if err != nil {
		return err
	}
	return r.workTransition(ctx, claim, usage.WallTime, `state='completed',result_refs=$6,usage=$7,
 lease_token='',lease_until=NULL,last_error='',updated_at=now()`, refs, used)
}

func (r *Repository) Retry(ctx context.Context, claim backgroundwork.Claim, delay time.Duration, usage backgroundwork.Usage, reason string) error {
	if delay < 0 || delay > 24*time.Hour || usage.Validate() != nil {
		return backgroundwork.ErrInvalidResult
	}
	used, err := workJSON(usage, 8<<10)
	if err != nil {
		return err
	}
	return r.workTransition(ctx, claim, usage.WallTime, `state='retry',retries=retries+1,
 not_before=now()+($6 * interval '1 millisecond'),usage=$7,last_error=$8,
 lease_token='',lease_until=NULL,updated_at=now()`, delay.Milliseconds(), used, boundedWorkReason(reason))
}

func (r *Repository) Checkpoint(ctx context.Context, claim backgroundwork.Claim, result backgroundwork.StepResult, usage backgroundwork.Usage) error {
	if result.Outcome != backgroundwork.OutcomeCheckpoint || result.Validate() != nil || usage.Validate() != nil {
		return backgroundwork.ErrInvalidResult
	}
	used, err := workJSON(usage, 8<<10)
	if err != nil {
		return err
	}
	return r.workTransition(ctx, claim, usage.WallTime, `state='checkpoint',checkpoint_ref=$6,
 not_before=now()+($7 * interval '1 millisecond'),usage=$8,
 lease_token='',lease_until=NULL,last_error='',updated_at=now()`,
		result.CheckpointRef, result.RetryAfter.Milliseconds(), used)
}

func (r *Repository) Fail(ctx context.Context, claim backgroundwork.Claim, failure backgroundwork.Failure, usage backgroundwork.Usage) error {
	if usage.Validate() != nil {
		return backgroundwork.ErrInvalidResult
	}
	used, err := workJSON(usage, 8<<10)
	if err != nil {
		return err
	}
	return r.workTransition(ctx, claim, usage.WallTime, `state='failed',usage=$6,last_error=$7,
 lease_token='',lease_until=NULL,updated_at=now()`, used, boundedWorkReason(failure.Reason))
}

func (r *Repository) Release(ctx context.Context, claim backgroundwork.Claim, release backgroundwork.Release) error {
	if release.RetryAfter < 0 || release.RetryAfter > 24*time.Hour {
		return backgroundwork.ErrInvalidResult
	}
	return r.workTransition(ctx, claim, 0, `state='retry',
 not_before=now()+($6 * interval '1 millisecond'),last_error=$7,
 lease_token='',lease_until=NULL,updated_at=now()`, release.RetryAfter.Milliseconds(), boundedWorkReason(release.Reason))
}

func (r *Repository) Cancel(ctx context.Context, tenant, jobID, reason string) error {
	if tenant == "" || len(jobID) != 64 || strings.TrimSpace(reason) == "" {
		return backgroundwork.ErrInvalidSpec
	}
	result, err := r.db.ExecContext(ctx, `UPDATE json_schema.background_jobs
SET state='canceled',last_error=$4,lease_token='',lease_until=NULL,updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND job_id=$3
 AND state IN ('pending','leased','retry','checkpoint')`,
		r.namespace, tenant, jobID, boundedWorkReason(reason))
	if err != nil {
		return err
	}
	changed, _ := result.RowsAffected()
	if changed != 1 {
		return backgroundwork.ErrStaleClaim
	}
	return nil
}

func boundedWorkReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if len(reason) > 512 {
		reason = reason[:512]
	}
	return reason
}
