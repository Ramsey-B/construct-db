package lakerecords

import (
	"context"
	"errors"
)

// Read one next page from the same generation, never from a refreshed raw cut.
// Concurrent coalescing retains the job's prior revision in the existing queue
// row. PostgreSQL keyset paging uses its primary key; neither Go memory nor the
// descriptor grows with the collection or queued population.
func (w *FieldValueWorker) nextChangePage(ctx context.Context, work fieldValueWork, job fieldValueJob) (fieldValueJob, error) {
	next := job
	if work.Backfill || !job.PagedChanges || job.ChangesDone || len(job.Changes) == 0 {
		return next, ErrEvidence
	}
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return next, err
	}
	defer tx.Rollback()
	current, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err != nil || current == nil || !sameFieldValueJob(*current, job) {
		return next, errors.Join(ErrConflict, err)
	}
	if err = w.admission.checkFieldValuePin(ctx, tx, work, current); err != nil {
		return next, err
	}
	next.ChangeCursor = job.Changes[len(job.Changes)-1].RecordHash
	next.Changes = nil
	rows, err := tx.QueryContext(ctx, `SELECT record_hash,record_id,
 CASE WHEN generation<=$3 THEN record_revision ELSE retained_revision END,
 CASE WHEN generation<=$3 THEN deleted ELSE retained_deleted END
 FROM lake_admission.field_value_changes
 WHERE namespace=$1 AND scope=$2 AND record_hash>$4
 AND (generation<=$3 OR retained_generation<=$3)
 ORDER BY record_hash LIMIT $5`, w.admission.namespace, work.Scope, job.Generation, next.ChangeCursor, maxFieldValueChangesPerTurn)
	if err != nil {
		return next, err
	}
	for rows.Next() {
		var change fieldValueChange
		if err = rows.Scan(&change.RecordHash, &change.RecordID, &change.Revision, &change.Deleted); err != nil {
			rows.Close()
			return next, err
		}
		next.Changes = append(next.Changes, change)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return next, err
	}
	next.ChangesDone = len(next.Changes) == 0
	if !validFieldValueJob(next) {
		return next, ErrEvidence
	}
	return next, tx.Commit()
}
