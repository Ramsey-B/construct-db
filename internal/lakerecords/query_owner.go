package lakerecords

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
)

// The local lifetime covers engine acquisition, execution and deferred cleanup.
// Marking closed and adding work share a mutex; Wait cannot race a new Add.
type queryLifetime struct {
	mu, closeMu sync.Mutex
	active      sync.WaitGroup
	closed      bool
}

func (l *queryLifetime) enter() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrQueryCut
	}
	l.active.Add(1)
	return nil
}

type queryOwner struct {
	mu       sync.Mutex
	id       string
	ready    bool
	external bool
	retired  bool               // Guarded by queryLifetime.closeMu; only local owners retire here.
	guard    *queryGuardBinding // Child-held kernel lock, retained until process exit.
}

// NewProcessQueryReader attaches to the private identity supplied by
// StartQueryProcess in QueryProcessOwnerEnv. It never creates/reopens an owner.
// Only trusted local embedded-engine workers may use this constructor; the owner
// is not client/model input, a PID or a transferable remote-reader lease.
func NewProcessQueryReader(a *Admission, load LoadTableSnapshot, owner string, options ...QueryReaderOptions) (*QueryReader, error) {
	b, err := hex.DecodeString(owner)
	if err != nil || len(b) != 24 || len(options) > 1 {
		return nil, ErrQueryCut
	}
	option := QueryReaderOptions{ProtectCuts: true}
	if len(options) == 1 {
		option = options[0]
		option.ProtectCuts = true
	}
	r, err := NewQueryReader(a, load, option)
	if err != nil {
		return nil, err
	}
	r.owner = &queryOwner{id: owner, ready: true, external: true}
	r.owner.guard, err = adoptQueryGuard(owner)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (o *queryOwner) matchesGuard(wire []byte) bool {
	if len(wire) == 0 {
		return o.guard == nil
	}
	var binding queryGuardBinding
	return o.guard != nil && json.Unmarshal(wire, &binding) == nil && binding == *o.guard
}

func (r *QueryReader) prepareQueryOwner(ctx context.Context) error {
	o := r.owner
	if o == nil {
		return ErrQueryCut
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.ready {
		return nil
	}
	if err := r.admission.createQueryOwner(ctx, o.id); err != nil {
		return err
	}
	o.ready = true
	return nil
}

// This short control-only lock orders creation/retirement even when creation's
// commit response is lost. Missing rows cannot be protected with FOR UPDATE.
// No engine/catalog/bucket work occurs under this lock.
func (a *Admission) lockQueryOwner(ctx context.Context, tx *sql.Tx, owner string) error {
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "lake-query-owner:"+a.namespace+":"+owner)
	return err
}

func (a *Admission) createQueryOwner(ctx context.Context, owner string) error {
	return a.createGuardedQueryOwner(ctx, owner, nil)
}

func (a *Admission) createGuardedQueryOwner(ctx context.Context, owner string, binding *queryGuardBinding) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockQueryOwner(ctx, tx, owner); err != nil {
		return err
	}
	var wire any
	if binding != nil {
		b, _ := json.Marshal(binding)
		wire = string(b)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.query_owners(namespace,owner,guard) VALUES($1,$2,$3::jsonb) ON CONFLICT DO NOTHING`, a.namespace, owner, wire); err != nil {
		return err
	}
	var matches bool
	if err = tx.QueryRowContext(ctx, `SELECT guard IS NOT DISTINCT FROM $3::jsonb FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2`, a.namespace, owner, wire).Scan(&matches); err != nil || !matches {
		return errors.Join(ErrEvidence, err)
	}
	return tx.Commit()
}

// Private: callers MUST have drained the owning reader, confirmed child exit,
// or know no child started. Missing rows and lost successful replies are safe to
// retry. Never expose a retire-by-token HTTP endpoint or infer exit from a timer.
func (a *Admission) retireQueryOwner(ctx context.Context, owner string) error {
	return a.retireGuardedQueryOwner(ctx, owner, nil)
}

func (a *Admission) retireGuardedQueryOwner(ctx context.Context, owner string, expected *queryGuardBinding) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockQueryOwner(ctx, tx, owner); err != nil {
		return err
	}
	var found string
	var wire []byte
	err = tx.QueryRowContext(ctx, `SELECT owner,guard FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2 FOR UPDATE`, a.namespace, owner).Scan(&found, &wire)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && expected != nil {
		var got queryGuardBinding
		if json.Unmarshal(wire, &got) != nil || got != *expected {
			return ErrEvidence
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND owner=$2`, a.namespace, owner); err != nil {
		return err
	}
	// Only an original guarded-file proof can retire mutators. Legacy ownerless
	// attempts and logical batch/maintenance recovery slots are never touched.
	var legacyUses bool
	if err = tx.QueryRowContext(ctx, `SELECT to_regclass('lake_admission.count_summary_generation_uses') IS NOT NULL`).Scan(&legacyUses); err != nil {
		return err
	}
	if expected != nil {
		if legacyUses {
			if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.count_summary_generation_uses WHERE namespace=$1 AND owner=$2`, a.namespace, owner); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.mutation_uses WHERE namespace=$1 AND owner=$2`, a.namespace, owner); err != nil {
			return err
		}
	} else {
		var mutations bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.mutation_uses WHERE namespace=$1 AND owner=$2)`, a.namespace, owner).Scan(&mutations); err != nil {
			return err
		}
		var generations bool
		if legacyUses {
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_generation_uses WHERE namespace=$1 AND owner=$2)`, a.namespace, owner).Scan(&generations); err != nil {
				return err
			}
		}
		if mutations || generations {
			return ErrEvidence
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2`, a.namespace, owner); err != nil {
		return err
	}
	return tx.Commit()
}
