package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
)

// Persisted BEFORE lake DML. Recomputing no-op status after an unknown commit
// would misclassify a successful changed write as an unchanged successor.
type publicationPlan struct {
	Seq       int64  `json:"seq"`
	Revision  int64  `json:"payload_revision"`
	Unchanged bool   `json:"unchanged"`
	Operation string `json:"lake_operation_id"`
}

func (s *Store) workHeads(ctx context.Context, w admissionWork) (map[string]Record, error) {
	done := publicationPhase(ctx, "heads.open", len(w.mutations))
	db, release, err := s.publicationDB(ctx, false)
	done()
	if err != nil {
		return nil, err
	}
	defer release()
	table, err := s.table(w.collection)
	if err != nil {
		return nil, err
	}
	done = publicationPhase(ctx, "heads.read", len(w.mutations))
	defer done()
	return readMutationHeads(ctx, db, table, nil, w.collection, w.mutations)
}

func candidatePlan(m Mutation, head Record, found bool, base, seq int64) (publicationPlan, error) {
	p := publicationPlan{Seq: seq, Revision: base + 1, Operation: m.OperationID}
	if base < 0 || base == math.MaxInt64 {
		return p, ErrEvidence
	}
	if !found {
		if base != 0 {
			return p, ErrEvidence
		}
		return p, nil
	}
	if head.Revision == base && head.Deleted == m.Delete && bytes.Equal(head.Raw, m.Raw) {
		p.Revision, p.Operation, p.Unchanged = base, head.OperationID, true
		return p, nil
	}
	// Legacy in-flight batches may have committed before this plan existed.
	// A matching operation is a changed replay, never a new no-op decision.
	if head.Revision == base+1 && head.OperationID == m.OperationID && head.Deleted == m.Delete && bytes.Equal(head.Raw, m.Raw) {
		return p, nil
	}
	if head.Revision != base {
		return p, ErrEvidence
	}
	return p, nil
}

func validPlan(p publicationPlan, m Mutation, base int64) bool {
	if p.Unchanged {
		return base > 0 && p.Revision == base && p.Operation != "" && p.Operation != m.OperationID
	}
	return base >= 0 && base < math.MaxInt64 && p.Revision == base+1 && p.Operation == m.OperationID
}

// prepare uses validated heads already read without a control lock. Another
// worker can advance while the read is in flight; its persisted plan takes
// precedence over our candidate.
func (a *Admission) prepare(ctx context.Context, w *admissionWork, heads map[string]Record) (bool, error) {
	ready := true
	for i, p := range w.plans {
		if p.Revision == 0 {
			ready = false
			continue
		}
		if !validPlan(p, w.mutations[i], w.base[i]) {
			return false, ErrEvidence
		}
	}
	if ready {
		return true, nil
	}
	candidates := make([]publicationPlan, len(w.mutations))
	var planErr error
	for i, m := range w.mutations {
		h, found := heads[m.Key.RecordID]
		p, err := candidatePlan(m, h, found, w.base[i], w.seqs[i])
		if err != nil {
			planErr = err
			break
		}
		candidates[i] = p
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var active sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT active_batch FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, w.scope).Scan(&active)
	if err != nil {
		return false, err
	}
	if !active.Valid || active.Int64 != w.batch {
		return false, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT seq,payload_revision,unchanged,lake_operation_id FROM lake_admission.receipts WHERE namespace=$1 AND scope=$2 AND batch=$3 AND NOT complete ORDER BY seq`, a.namespace, w.scope, w.batch)
	if err != nil {
		return false, err
	}
	i, planned := 0, 0
	for rows.Next() {
		var seq int64
		var rev sql.NullInt64
		var same sql.NullBool
		var op sql.NullString
		if err = rows.Scan(&seq, &rev, &same, &op); err != nil {
			rows.Close()
			return false, err
		}
		if i >= len(w.seqs) || seq != w.seqs[i] || rev.Valid != same.Valid || rev.Valid != op.Valid {
			rows.Close()
			return false, ErrEvidence
		}
		if rev.Valid {
			p := publicationPlan{seq, rev.Int64, same.Bool, op.String}
			if !validPlan(p, w.mutations[i], w.base[i]) {
				rows.Close()
				return false, ErrEvidence
			}
			w.plans[i] = p
			planned++
		}
		i++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return false, err
	}
	if i != len(w.seqs) || (planned != 0 && planned != i) {
		return false, ErrEvidence
	}
	if planned == i {
		return true, nil
	}
	if planErr != nil {
		return false, planErr
	}
	wire, _ := json.Marshal(candidates)
	r, err := tx.ExecContext(ctx, `UPDATE lake_admission.receipts r SET payload_revision=i.payload_revision,unchanged=i.unchanged,lake_operation_id=i.lake_operation_id
 FROM jsonb_to_recordset($3::jsonb) AS i(seq BIGINT,payload_revision BIGINT,unchanged BOOLEAN,lake_operation_id TEXT)
 WHERE r.namespace=$1 AND r.scope=$2 AND r.seq=i.seq AND NOT r.complete AND r.payload_revision IS NULL`, a.namespace, w.scope, string(wire))
	if err != nil {
		return false, err
	}
	if n, e := r.RowsAffected(); e != nil || n != int64(i) {
		return false, ErrEvidence
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	w.plans = candidates
	return true, nil
}

func (a *Admission) publish(ctx context.Context, w admissionWork, batch *mutationBatch) error {
	changed := make([]Mutation, 0, len(w.mutations))
	for i, m := range w.mutations {
		p := w.plans[i]
		if !validPlan(p, m, w.base[i]) {
			return ErrEvidence
		}
		if !p.Unchanged {
			m.ExpectedRevision = p.Revision - 1
			changed = append(changed, m)
		}
	}
	if len(changed) > 0 {
		identity, err := a.beginMutationIdentity(ctx, w)
		if err != nil {
			return err
		}
		var saveLiveDelta func(int64) error
		if identity != nil && identity.Proven && identity.LiveRows.Valid {
			saveLiveDelta = func(delta int64) error {
				return a.saveMutationPopulation(ctx, w, *identity, delta, batch.heads, changed)
			}
		}
		results, err := a.store.applyMutationBatch(ctx, batch, changed, saveLiveDelta)
		if err != nil {
			return err
		}
		if len(results) != len(changed) {
			return ErrEvidence
		}
		for i, r := range results {
			if r.Revision != changed[i].ExpectedRevision+1 {
				return ErrEvidence
			}
		}
		if err = a.finishMutationIdentity(ctx, w, identity, changed, results[0].verifiedSnapshot); err != nil {
			return err
		}
		if len(changed) == len(w.mutations) {
			return nil
		} // Already verified together by ApplyBatch.
	}
	// Mixed/no-op batches still require a fresh, single-cut verification of ALL
	// members. Success for the changed subset cannot acknowledge the whole batch.
	_ = batch.tx.Rollback() // Releases the read-only transaction on an all-no-op turn.
	heads, err := a.store.workHeads(ctx, w)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnknown, err)
	}
	for i, m := range w.mutations {
		p := w.plans[i]
		h, found := heads[m.Key.RecordID]
		if !found || h.Revision != p.Revision || h.OperationID != p.Operation || h.Deleted != m.Delete || !bytes.Equal(h.Raw, m.Raw) {
			return ErrUnknown
		}
	}
	return nil
}
