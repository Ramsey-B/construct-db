package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"jsonstorage/internal/backgroundwork"
)

func (r *Repository) ClaimRelated(ctx context.Context, first backgroundwork.Claim, lease time.Duration, limit int) ([]backgroundwork.Claim, error) {
	if first.Validate() != nil || limit < 1 || limit >= backgroundwork.MaxClaimBatch || lease < time.Second || lease > 10*time.Minute {
		return nil, backgroundwork.ErrInvalidClaim
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT spec FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant=$2 AND job_id=$3 AND state='leased' AND attempt=$4 AND lease_token=$5 AND lease_until>now()
FOR UPDATE`, r.namespace, first.Spec.Tenant, first.JobID, int64(first.Attempt), first.LeaseToken).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil, backgroundwork.ErrStaleClaim
	}
	if err != nil {
		return nil, err
	}
	var spec backgroundwork.JobSpec
	if json.Unmarshal(raw, &spec) != nil {
		return nil, backgroundwork.ErrInvalidClaim
	}
	id, err := spec.ID()
	if err != nil || id != first.JobID || spec.SchedulingGroup != first.Spec.SchedulingGroup || spec.ServiceWeight != first.Spec.ServiceWeight {
		return nil, backgroundwork.ErrInvalidClaim
	}
	// Match ordinary Claim's final admission lock. Even if the first lease
	// expires during this transaction, another claimer cannot admit this same
	// group before the additional live leases become visible. Other groups are
	// intentionally independent and may already be leased.
	var admitted bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text)::text,0))`, r.namespace, spec.Tenant).Scan(&admitted); err != nil {
		return nil, err
	}
	if !admitted {
		return nil, nil
	}
	var alone bool
	if err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant=$2 AND job_id<>$3 AND kind=$4 AND scheduling_group=$5
AND state='leased' AND lease_until>now())`, r.namespace, spec.Tenant, first.JobID, spec.Kind, spec.SchedulingGroup).Scan(&alone); err != nil {
		return nil, err
	}
	if !alone {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT job_id,spec FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant=$2 AND kind=$3 AND handler_version=$4 AND scheduling_group=$5 AND policy_revision=$6
AND job_id<>$7 AND not_before<=now() AND (state IN ('pending','retry','checkpoint') OR (state='leased' AND lease_until<=now()))
AND COALESCE((spec->>'ServiceWeight')::integer,0)=$8
ORDER BY priority DESC,not_before,updated_at,job_id LIMIT $9 FOR UPDATE SKIP LOCKED`, r.namespace, spec.Tenant, spec.Kind, spec.HandlerVersion, spec.SchedulingGroup, spec.PolicyRevision, first.JobID, spec.ServiceWeight, limit)
	if err != nil {
		return nil, err
	}
	var claims []backgroundwork.Claim
	for rows.Next() {
		var c backgroundwork.Claim
		if err = rows.Scan(&c.JobID, &raw); err != nil {
			break
		}
		if err = json.Unmarshal(raw, &c.Spec); err != nil {
			break
		}
		claims = append(claims, c)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	for i := range claims {
		c := &claims[i]
		c.LeaseToken, err = workLeaseToken()
		if err != nil {
			return nil, err
		}
		err = tx.QueryRowContext(ctx, `UPDATE json_schema.background_jobs SET state='leased',attempt=attempt+1,
lease_token=$4,lease_until=now()+($5*interval '1 millisecond'),updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND job_id=$3 RETURNING attempt,retries,checkpoint_ref`, r.namespace, spec.Tenant, c.JobID, c.LeaseToken, lease.Milliseconds()).Scan(&c.Attempt, &c.Retries, &c.CheckpointRef)
		if err != nil {
			return nil, err
		}
		if err = c.Validate(); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return claims, nil
}

var _ backgroundwork.RelatedClaimer = (*Repository)(nil)
