package schemapg

import (
	"context"
	"database/sql"
	"errors"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// SemanticWorkState is a narrow coordination read used immediately before a
// provider call. current is true only when fingerprint is still the collection's
// latest semantic structure. enrichmentActive lets relationship exploration wait
// for the matching collection-summary job, so it can consume the generated hint
// without racing (and then wasting) a second hosted call.
//
// It is deliberately independent of foreground schema/query reads. Those continue
// to use the current atomic catalog generation and never wait for background work.
func (r *Repository) SemanticWorkState(ctx context.Context, c jsonprofile.Collection, fingerprint string) (current, enrichmentActive bool, err error) {
	if c.Validate() != nil || len(fingerprint) != 64 {
		return false, false, schemacatalog.ErrSearch
	}
	err = r.db.QueryRowContext(ctx, `SELECT current.semantic_fingerprint=$4,
EXISTS(SELECT 1 FROM json_schema.background_jobs job
 WHERE job.namespace=$1 AND job.tenant=$2 AND job.target=$3
  AND job.kind='semantic_enrichment'
  AND job.state IN ('pending','leased','retry','checkpoint'))
FROM json_schema.current current
WHERE current.namespace=$1 AND current.tenant=$2 AND current.collection=$3`,
		r.namespace, c.TenantID, c.CollectionID, fingerprint).Scan(&current, &enrichmentActive)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, schemacatalog.ErrNotFound
	}
	return current, enrichmentActive, err
}

// BeginSemanticModelCall records the exact durable job attempt immediately before
// a provider request. The update is also a final current-fingerprint/lease fence:
// false means this attempt has already been superseded and must not spend a call.
// Input units are the bounded serialized request bytes used by the existing worker
// accounting; provider adapters may additionally report tokenizer-specific usage.
func (r *Repository) BeginSemanticModelCall(ctx context.Context, claim backgroundwork.Claim, inputUnits int64) (bool, error) {
	if claim.Validate() != nil || inputUnits < 0 || inputUnits > 64<<20 {
		return false, backgroundwork.ErrInvalidClaim
	}
	fingerprint := ""
	for _, input := range claim.Spec.Inputs {
		if input.Name == "fingerprint" {
			fingerprint = input.Value
			break
		}
	}
	if len(fingerprint) != 64 {
		return false, backgroundwork.ErrInvalidClaim
	}
	result, err := r.db.ExecContext(ctx, `UPDATE json_schema.background_jobs job
SET model_calls_started=model_calls_started+1,
 model_input_units_started=model_input_units_started+$6,
 updated_at=now()
WHERE job.namespace=$1 AND job.tenant=$2 AND job.job_id=$3
 AND job.state='leased' AND job.attempt=$4 AND job.lease_token=$5
 AND job.lease_until>now()
 AND EXISTS(SELECT 1 FROM json_schema.current current
  WHERE current.namespace=job.namespace AND current.tenant=job.tenant
   AND current.collection=job.target AND current.semantic_fingerprint=$7)`,
		r.namespace, claim.Spec.Tenant, claim.JobID, int64(claim.Attempt), claim.LeaseToken, inputUnits, fingerprint)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed == 1, err
}
