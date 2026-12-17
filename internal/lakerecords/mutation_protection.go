package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// All publishers/maintenance workers must be upgraded and old runtimes fenced
// before relying on this protocol. Init cannot retroactively register their IO.
// These registrations are not leases: crash/unknown cleanup remains protected.
const mutationProtectionDDL = `ALTER TABLE lake_admission.collections ADD COLUMN IF NOT EXISTS retention_generation BIGINT;
ALTER TABLE lake_admission.query_scopes ADD COLUMN IF NOT EXISTS protect_mutations BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS lake_admission.mutation_uses (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, token TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('publication','maintenance')),
 generation BIGINT NOT NULL CHECK(generation>0),
 PRIMARY KEY(namespace,scope,token),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
ALTER TABLE lake_admission.mutation_uses ADD COLUMN IF NOT EXISTS owner TEXT;
CREATE INDEX IF NOT EXISTS lake_mutation_owner ON lake_admission.mutation_uses(namespace,owner) WHERE owner IS NOT NULL;`

const MaxMutationUses = 64 // Per collection, including unresolved old attempts.

// NewProcessAdmission binds mutations to the inherited local runtime guard.
// Use only in trusted workers launched by a guarded StartQueryProcess/QueryRuntime.
// It does not create owners, adopt legacy attempts, or authorize remote execution.
func NewProcessAdmission(control *sql.DB, store *Store, namespace, owner string) (*Admission, error) {
	a, err := NewAdmission(control, store, namespace)
	if err != nil {
		return nil, err
	}
	if !validGuardOwner(owner) {
		return nil, ErrEvidence
	}
	binding, err := adoptQueryGuard(owner)
	if err != nil {
		return nil, err
	}
	if binding == nil || binding.Namespace != namespace {
		return nil, ErrEvidence
	}
	a.mutationOwner = &queryOwner{id: owner, guard: binding, ready: true, external: true}
	return a, nil
}

// Caller holds the collection row lock, shared with retention and both claimers.
// Registration and claim commit together, before any catalog/engine/bucket IO.
func (a *Admission) registerMutationUse(ctx context.Context, tx *sql.Tx, scope, kind string, generation int64) (string, error) {
	var owner any
	if o := a.mutationOwner; o != nil {
		var wire []byte
		// Retirement takes FOR UPDATE. Registering after retirement must fail,
		// including a worker retaining an old private identity after restart.
		err := tx.QueryRowContext(ctx, `SELECT guard FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2 FOR SHARE`, a.namespace, o.id).Scan(&wire)
		if err != nil || o.guard == nil || !o.matchesGuard(wire) {
			return "", errors.Join(ErrEvidence, err)
		}
		owner = o.id
	}
	token, err := protectionToken()
	if err != nil {
		return "", err
	}
	var found string
	err = tx.QueryRowContext(ctx, `INSERT INTO lake_admission.mutation_uses(namespace,scope,token,kind,generation,owner)
 SELECT $1,$2,$3,$4,$5,$7 WHERE (SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1 AND scope=$2)<$6 RETURNING token`, a.namespace, scope, token, kind, generation, MaxMutationUses, owner).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrBackpressure
	}
	if err != nil {
		return "", err
	}
	return token, nil
}

// Private, per invocation: only after this invocation's synchronous IO returned
// (including rows/process cleanup), or no IO began. Another attempt finishing the
// same batch/job does not remove this token. Unknown cleanup is never timed out.
func (a *Admission) finishMutationUse(scope, token string) error {
	if token == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		_, err = a.control.ExecContext(ctx, `DELETE FROM lake_admission.mutation_uses WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, token)
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	return err
}

// lockMutationRetention establishes the collection-first lock order. A completed
// batch/job alone is insufficient: overlapping old attempts may still use files.
func (a *Admission) lockMutationRetention(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection) (sql.NullInt64, error) {
	var tenant, collection string
	var generation sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT tenant,collection,retention_generation FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(c)).Scan(&tenant, &collection, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return generation, ErrNotFound
	}
	if err == nil && (tenant != c.TenantID || collection != c.CollectionID) {
		err = ErrEvidence
	}
	return generation, err
}

func (a *Admission) reserveMutationRetention(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection, generation int64) error {
	scope := scopeKey(c)
	var busy bool
	err := tx.QueryRowContext(ctx, `SELECT active_batch IS NOT NULL
 OR EXISTS(SELECT 1 FROM lake_admission.mutation_uses u WHERE u.namespace=c.namespace AND u.scope=c.scope)
 OR EXISTS(SELECT 1 FROM lake_admission.maintenance m WHERE m.namespace=c.namespace AND m.scope=c.scope AND NOT m.complete AND (m.active OR m.snapshot IS NOT NULL))
 FROM lake_admission.collections c WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&busy)
	if err != nil {
		return err
	}
	if busy {
		return ErrBackpressure
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET retention_generation=$3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, generation)
	return err
}
