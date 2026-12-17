package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type admissionWork struct {
	scope          string
	collection     jsonprofile.Collection
	batch, attempt int64
	mutations      []Mutation
	seqs           []int64
	bytes          int64
	base           []int64
	plans          []publicationPlan
	use            string
}

// claim freezes membership before any lake I/O. ready_at bounds initial batching
// and throttles retries;
// NOT a storage fencing lease. Overlapping workers can only retry the same
// immutable active batch; revisions and catalog CAS protect late lake writes.
func (a *Admission) claim(ctx context.Context) (admissionWork, bool, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return admissionWork{}, false, err
	}
	defer tx.Rollback()
	var w admissionWork
	var active sql.NullInt64
	var next int64
	err = tx.QueryRowContext(ctx, `SELECT scope,tenant,collection,active_batch,next_batch,attempt FROM lake_admission.collections
 WHERE namespace=$1 AND pending>0 AND ready_at<=clock_timestamp() AND retention_generation IS NULL
 AND (SELECT count(*) FROM lake_admission.mutation_uses u WHERE u.namespace=collections.namespace AND u.scope=collections.scope)<$2
 AND NOT EXISTS(SELECT 1 FROM lake_admission.maintenance m
 WHERE m.namespace=collections.namespace AND m.scope=collections.scope AND NOT m.complete
 AND (m.active OR (NOT m.separate_commit AND collections.active_batch IS NULL AND NOT collections.maintenance_yield)))
 ORDER BY ready_at,scope LIMIT 1 FOR UPDATE SKIP LOCKED`, a.namespace, MaxMutationUses).Scan(&w.scope, &w.collection.TenantID, &w.collection.CollectionID, &active, &next, &w.attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return w, false, nil
	}
	if err != nil {
		return w, false, err
	}
	// The candidate SELECT's statement snapshot can precede a maintenance
	// transition even when its collection lock is acquired afterward. Recheck
	// under the acquired row lock using a fresh READ COMMITTED statement snapshot.
	// Every maintenance transition takes this same lock before changing the slot.
	var maintenanceBlocked bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.maintenance m JOIN lake_admission.collections c USING(namespace,scope)
 WHERE m.namespace=$1 AND m.scope=$2 AND NOT m.complete AND (m.active OR (NOT m.separate_commit AND c.active_batch IS NULL AND NOT c.maintenance_yield)))
 OR EXISTS(SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 AND retention_generation IS NOT NULL)
 OR (SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1 AND scope=$2)>=$3`, a.namespace, w.scope, MaxMutationUses).Scan(&maintenanceBlocked)
	if err != nil || maintenanceBlocked {
		return w, false, err
	}
	if active.Valid {
		w.batch = active.Int64
	} else {
		w.batch = next
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.seq,h.record_id,r.operation_id,r.revision,r.deleted,r.raw,r.digest,r.input_size,h.published_revision,h.payload_revision,r.payload_revision,r.unchanged,r.lake_operation_id
 FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash)
 WHERE r.namespace=$1 AND r.scope=$2 AND NOT r.complete AND ($3::bigint IS NULL OR r.batch=$3)
 ORDER BY r.seq LIMIT 129`, a.namespace, w.scope, active)
	if err != nil {
		return w, false, err
	}
	seen := map[string]bool{}
	for rows.Next() {
		var m Mutation
		var seq, size int64
		var digest string
		var published, base int64
		var payload sql.NullInt64
		var unchanged sql.NullBool
		var op sql.NullString
		m.Key.Collection = w.collection
		if err = rows.Scan(&seq, &m.Key.RecordID, &m.OperationID, &m.ExpectedRevision, &m.Delete, &m.Raw, &digest, &size, &published, &base, &payload, &unchanged, &op); err != nil {
			rows.Close()
			return w, false, err
		}
		m.ExpectedRevision--
		if err = a.store.validate(m); err != nil || hashString(string(m.Raw)) != digest || size != int64(len(m.Raw)+len(m.Key.TenantID)+len(m.Key.CollectionID)+len(m.Key.RecordID)+len(m.OperationID)) {
			rows.Close()
			return w, false, ErrEvidence
		}
		if seen[m.Key.RecordID] || len(w.mutations) == MaxBatchRecords || !withinBatchBytes(len(w.mutations)+1, w.bytes+size) {
			if active.Valid {
				rows.Close()
				return w, false, ErrEvidence
			}
			break // Prefix order preserves per-key sequencing without an unbounded scan.
		}
		if m.ExpectedRevision != published || payload.Valid != unchanged.Valid || payload.Valid != op.Valid {
			rows.Close()
			return w, false, ErrEvidence
		}
		w.base = append(w.base, base)
		w.plans = append(w.plans, publicationPlan{Seq: seq, Revision: payload.Int64, Unchanged: unchanged.Bool, Operation: op.String})
		seen[m.Key.RecordID] = true
		w.mutations = append(w.mutations, m)
		w.seqs = append(w.seqs, seq)
		w.bytes += size
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return w, false, err
	}
	if len(w.mutations) == 0 {
		return w, false, ErrEvidence
	}
	if !active.Valid {
		var assigned sql.Result
		assigned, err = tx.ExecContext(ctx, `UPDATE lake_admission.receipts SET batch=$3 WHERE namespace=$1 AND scope=$2 AND seq=ANY($4::bigint[]) AND NOT complete AND batch IS NULL`, a.namespace, w.scope, w.batch, w.seqs)
		if err != nil {
			return w, false, err
		}
		if count, e := assigned.RowsAffected(); e != nil || count != int64(len(w.seqs)) {
			return w, false, ErrEvidence
		}
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET active_batch=$3,next_batch=next_batch+1 WHERE namespace=$1 AND scope=$2`, a.namespace, w.scope, w.batch)
		if err != nil {
			return w, false, err
		}
	}
	w.attempt++
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET attempt=$3,ready_at=clock_timestamp()+interval '1 second' WHERE namespace=$1 AND scope=$2`, a.namespace, w.scope, w.attempt)
	if err != nil {
		return w, false, err
	}
	w.use, err = a.registerMutationUse(ctx, tx, w.scope, "publication", w.batch)
	if err != nil {
		return w, false, err
	}
	if err = tx.Commit(); err != nil {
		return w, false, err
	}
	return w, true, nil
}

func (a *Admission) finish(ctx context.Context, w admissionWork) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var active sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT active_batch FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, w.scope).Scan(&active)
	if err != nil {
		return err
	}
	if !active.Valid || active.Int64 != w.batch {
		return nil
	} // Another worker already completed this immutable batch.
	updated, err := tx.ExecContext(ctx, `UPDATE lake_admission.heads h SET published_revision=r.revision,payload_revision=r.payload_revision
 FROM lake_admission.receipts r WHERE r.namespace=$1 AND r.scope=$2 AND r.batch=$3 AND NOT r.complete
 AND h.namespace=r.namespace AND h.scope=r.scope AND h.record_hash=r.record_hash
 AND h.published_revision=r.revision-1 AND r.payload_revision IS NOT NULL`, a.namespace, w.scope, w.batch)
	if err != nil {
		return err
	}
	if n, e := updated.RowsAffected(); e != nil || n != int64(len(w.mutations)) {
		return ErrEvidence
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.receipts SET complete=true,raw=NULL WHERE namespace=$1 AND scope=$2 AND batch=$3 AND NOT complete`, a.namespace, w.scope, w.batch)
	if err != nil {
		return err
	}
	if count, e := result.RowsAffected(); e != nil || count != int64(len(w.mutations)) {
		return ErrEvidence
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.record_identity_writes WHERE namespace=$1 AND scope=$2 AND batch=$3`, a.namespace, w.scope, w.batch)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET pending=pending-$3,pending_bytes=pending_bytes-$4,active_batch=NULL,maintenance_yield=false,ready_at=clock_timestamp() WHERE namespace=$1 AND scope=$2`, a.namespace, w.scope, len(w.mutations), w.bytes)
	if err != nil {
		return err
	}
	if err = a.requestSchemaRefresh(ctx, tx, w.scope); err != nil {
		return err
	}
	if err = a.requestProjectionArtifact(ctx, tx, w.scope); err != nil {
		return err
	}
	if err = a.requestFieldValueRefresh(ctx, tx, w); err != nil {
		return err
	}
	return tx.Commit()
}

// Step is one bounded worker turn. A failed/unknown publish leaves the SAME
// durable batch pending. No later collection batch starts until finish commits.
// PostgreSQL locks are never held while waiting for the lake. Completed receipts
// keep fingerprints/revisions but release every pending raw payload atomically.
func (a *Admission) Step(ctx context.Context) (worked bool, result error) {
	done := publicationPhase(ctx, "claim", 0)
	w, found, err := a.claim(ctx)
	defer func() {
		// Discard failed reused engines before retiring the attempt, not after
		// Step returns to Run. The registration covers engine cleanup as well.
		if result != nil && a.store.sessions != nil {
			a.store.sessions.close()
		}
		result = errors.Join(result, a.finishMutationUse(w.scope, w.use))
	}()
	done()
	if err != nil || !found {
		if err != nil {
			err = a.deferRetry(ctx, w, err)
		}
		return false, err
	}
	batch, err := a.store.beginMutationBatch(ctx, w.mutations)
	if err != nil {
		return true, a.deferRetry(ctx, w, err)
	}
	defer batch.close()
	done = publicationPhase(ctx, "prepare", len(w.mutations))
	active, err := a.prepare(ctx, &w, batch.heads)
	done()
	if err != nil {
		return true, a.deferRetry(ctx, w, err)
	}
	if !active {
		return true, nil
	}
	done = publicationPhase(ctx, "publish", len(w.mutations))
	err = a.publish(ctx, w, batch)
	done()
	if err != nil {
		return true, a.deferRetry(ctx, w, err)
	}
	done = publicationPhase(ctx, "finish", len(w.mutations))
	err = a.finish(ctx, w)
	done()
	if err != nil {
		return true, a.deferRetry(ctx, w, fmt.Errorf("publication visible, receipt completion unresolved: %w", err))
	}
	return true, nil
}

// A corrupt/unsupported collection must not monopolize the ordered ready index.
// Attempt matching prevents an old failure from rescheduling a newer claimant.
// This is only scheduling backoff; it does not authorize any lake write.
func (a *Admission) deferRetry(ctx context.Context, w admissionWork, cause error) error {
	if w.scope == "" {
		return cause
	}
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp()+interval '1 second' WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND pending>0`, a.namespace, w.scope, w.attempt)
	return errors.Join(cause, err)
}

// Run automatically resumes durable pending work, including after reconstruction
// in another process. Each turn has a deadline; failures wait rather than spin.
// The observer receives errors for diagnostics and must not block. Callers can
// run a bounded worker pool; different collections do not share a writer lock.
func (a *Admission) Run(ctx context.Context, poll time.Duration, observe func(error)) error {
	if poll < 10*time.Millisecond || poll > time.Minute {
		return errors.New("worker poll interval outside bounds")
	}
	// Each automatic publisher owns at most two independent engines. Do not put
	// them on the shared Admission: concurrent Run calls and query readers must
	// remain independent. Step retains its cold, one-shot contract.
	sessions := &publicationSessions{}
	defer sessions.close()
	store := *a.store
	store.sessions = sessions
	worker := *a
	worker.store = &store
	var nextCleanup time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(nextCleanup) {
			cleanup, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := a.RetireReceipts(cleanup)
			cancel()
			if err != nil && observe != nil {
				observe(err)
			}
			nextCleanup = time.Now().Add(time.Second)
		}
		turn, cancel := context.WithTimeout(ctx, 30*time.Second)
		worked, err := worker.Step(turn)
		cancel()
		if err != nil {
			sessions.close()
		}
		if err != nil && observe != nil {
			observe(err)
		}
		if worked && err == nil {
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
