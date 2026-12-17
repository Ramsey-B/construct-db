package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// The remote SQL journal cannot prove that a local native append has stopped.
// Keep a separate reference to the EXISTING process owner on the root before IO.
// In the supervised host, the native child inherits that owner's kernel guard.
// Guard recovery cannot remove the owner while any descendant survives. Direct
// in-process callers use a private owner that is retired only after synchronous
// registration returns; losing such a caller deliberately retains protection.
func (a *Admission) projectionAppendStopped(ctx context.Context, tx *sql.Tx, s projectionRegistration) error {
	if s.AppendOwner == "" {
		return nil
	}
	if !validGuardOwner(s.AppendOwner) {
		return ErrEvidence
	}
	var owner string
	err := tx.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2 FOR SHARE`, a.namespace, s.AppendOwner).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // Only confirmed exit/drain (never a deadline) removes owners.
	}
	if err != nil {
		return err
	}
	return ErrBackpressure
}

func (p *TrinoProjectionRegistrar) appendPage(ctx context.Context, use *trinoQueryUse, s *projectionRegistration) error {
	a := use.a
	owner := a.mutationOwner
	local := owner == nil
	if local {
		id, err := protectionToken()
		if err != nil {
			return err
		}
		owner = &queryOwner{id: id}
		// Even an unknown create must be retired. No append starts on error.
		defer func() {
			work, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = a.retireQueryOwner(work, id)
		}()
		if err := a.createQueryOwner(ctx, id); err != nil {
			return err
		}
	}
	if err := p.beginAppend(ctx, use, s, owner); err != nil {
		return err
	}
	// RegisterBulkFiles is synchronous: native command cancellation kills and
	// reaps the exact child before returning. A reply-loss error still means the
	// local IO stopped; the Pending receipt remains for catalog reconciliation.
	err := p.register(ctx, s.Table, TableSnapshot{TableUUID: s.UUID, SnapshotID: s.Snapshot}, s.Pending.Operation, s.Pending.IdempotencyKey, s.Pending.Files)
	work, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A timed-out/fenced remote use may no longer checkpoint, but only THIS
	// invocation can release its local hold after return. Never clear a successor.
	res, releaseErr := a.control.ExecContext(work, `UPDATE lake_admission.projection_artifact_objects SET native_binding=native_binding-'append_owner' WHERE namespace=$1 AND location=$2 AND native_binding->>'execution'=$3 AND native_binding->>'append_owner'=$4`, a.namespace, s.Artifact.Location, use.id, owner.id)
	releaseErr = trinoQueryAffected(res, releaseErr)
	if releaseErr == nil {
		s.AppendOwner = ""
	}
	return errors.Join(err, releaseErr)
}

func (p *TrinoProjectionRegistrar) beginAppend(ctx context.Context, use *trinoQueryUse, s *projectionRegistration, owner *queryOwner) error {
	a := use.a
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = use.lock(ctx, tx); err != nil {
		return err
	}
	var wire []byte
	if err = tx.QueryRowContext(ctx, `SELECT guard FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2 FOR SHARE`, a.namespace, owner.id).Scan(&wire); err != nil || !owner.matchesGuard(wire) {
		return errors.Join(ErrEvidence, err)
	}
	before := s.wire()
	s.AppendOwner = owner.id
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$5::jsonb WHERE namespace=$1 AND location=$2 AND native_binding->>'execution'=$3 AND native_binding=$4::jsonb AND state IN ('current','reclaim')`, a.namespace, s.Artifact.Location, use.id, before, s.wire())
	if err = trinoQueryAffected(res, err); err != nil {
		return err
	}
	return tx.Commit()
}
