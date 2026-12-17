package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// FieldValueCompactionExecutor is the narrow trusted port implemented by the
// isolated Iceberg maintenance process. The executor must exact-CAS the base,
// make its operation replayable, and return only a freshly verified snapshot.
type FieldValueCompactionExecutor interface {
	CompactFieldValue(context.Context, string, string, int64, TableSnapshot) (MaintenanceOutcome, error)
}

type fieldValueCompactionCut struct {
	table, operation string
	generation       int64
	base             TableSnapshot
}

// FieldValueCompactionResult is operator evidence for one exact, bounded turn.
// Active distinguishes a deferred shard from an executed turn; Outcome reports
// the physical reduction without exposing table credentials or object paths.
type FieldValueCompactionResult struct {
	Table      string             `json:"table"`
	Active     bool               `json:"active"`
	Generation int64              `json:"generation,omitempty"`
	Outcome    MaintenanceOutcome `json:"outcome"`
}

func fieldValueCompactionOperation(namespace, table, uuid string, snapshot, generation int64) string {
	return fmt.Sprintf("fvcompact_%s_%d", hashString(namespace+":"+table+":"+uuid+":"+strconv.FormatInt(snapshot, 10)), generation)
}

// beginFieldValueCompaction establishes a durable per-shard write fence. New
// readers may continue to pin the old published snapshot while compacting;
// derived writers and reclamation cannot enter until publication releases it.
func (a *Admission) beginFieldValueCompaction(ctx context.Context, table string, force bool) (fieldValueCompactionCut, bool, error) {
	var out fieldValueCompactionCut
	if !identifier.MatchString(table) {
		return out, false, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, false, err
	}
	defer tx.Rollback()
	var uuid, snapshot, state string
	var generation int64
	var due, waiting bool
	err = tx.QueryRowContext(ctx, `SELECT table_uuid,observed_snapshot,reclaim_state,reclaim_generation,compaction_due,writer_wait_until>clock_timestamp()
FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, a.namespace, table).
		Scan(&uuid, &snapshot, &state, &generation, &due, &waiting)
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, ErrNotFound
	}
	if err != nil {
		return out, false, err
	}
	id, parseErr := strconv.ParseInt(snapshot, 10, 64)
	if parseErr != nil || id <= 0 || uuid == "" {
		return out, false, ErrEvidence
	}
	if state == "compacting" {
		out = fieldValueCompactionCut{table: table, generation: generation,
			operation: fieldValueCompactionOperation(a.namespace, table, uuid, id, generation),
			base:      TableSnapshot{TableUUID: uuid, SnapshotID: id}}
		return out, true, tx.Commit()
	}
	if state != "idle" || !force && (!due || waiting) {
		return out, false, nil
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2 AND until_at<=clock_timestamp()`, a.namespace, table); err != nil {
		return out, false, err
	}
	var writes int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&writes); err != nil {
		return out, false, err
	}
	if writes != 0 {
		return out, false, nil
	}
	generation++
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards
SET reclaim_state='compacting',reclaim_generation=$3
WHERE namespace=$1 AND table_name=$2 AND reclaim_state='idle'`, a.namespace, table, generation); err != nil {
		return out, false, err
	}
	out = fieldValueCompactionCut{table: table, generation: generation,
		operation: fieldValueCompactionOperation(a.namespace, table, uuid, id, generation),
		base:      TableSnapshot{TableUUID: uuid, SnapshotID: id}}
	return out, true, tx.Commit()
}

func (a *Admission) publishFieldValueCompaction(ctx context.Context, cut fieldValueCompactionCut, after TableSnapshot, noop bool) error {
	if cut.table == "" || cut.operation == "" || cut.generation < 1 || !validSnapshot(cut.base) || !validSnapshot(after) ||
		after.TableUUID != cut.base.TableUUID || after.SnapshotID <= 0 || noop != (after.SnapshotID == cut.base.SnapshotID) {
		return ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Capture takes work before shard. Lock all eligible descriptors in
	// scope order first, even on a terminal no-op. Skipping a busy peer
	// could strand its old snapshot indefinitely. The final shard CAS
	// verifies the entire fence in this transaction, so a stale publisher
	// rolls back the descriptor updates as well.
	// Compaction changes only physical layout. Every complete idle descriptor
	// for this table UUID can therefore move to the verified current cut while
	// retaining its independent content revision. Restricting the rebind to the
	// immediately previous snapshot strands older per-collection cuts forever
	// and prevents the exact reclaimer from deleting the replaced files. A
	// scope with pending semantic work (including jobless incremental work)
	// retains its older cut until that work
	// publishes; active reader pins are protected independently.
	column := "derived"
	if strings.HasSuffix(cut.table, "_p") {
		column = "posting"
	}
	// The column is selected internally, never supplied by a caller.
	if _, err = tx.ExecContext(ctx, `WITH eligible AS MATERIALIZED (
 SELECT scope FROM lake_admission.field_value_work
 WHERE namespace=$1 AND `+column+`_table_name=$2 AND `+column+`_table_uuid=$3
 AND coverage_status='complete' AND requested=completed AND NOT backfill_required
 AND job_generation IS NULL AND `+column+`_snapshot IS DISTINCT FROM $4
 ORDER BY scope FOR UPDATE
)
UPDATE lake_admission.field_value_work w SET `+column+`_snapshot=$4
FROM eligible e WHERE w.namespace=$1 AND w.scope=e.scope`,
		a.namespace, cut.table, cut.base.TableUUID, fmtSnapshot(after.SnapshotID)); err != nil {
		return err
	}
	// A rewrite can publish just after the last expiration turn. Schedule
	// the replaced cut even if no further writes arrive. No-ops leave the
	// independent cleanup counter unchanged.
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET
observed_snapshot=$4,reclaim_state='idle',compaction_due=$5,
commits_since_compaction=CASE WHEN $5 THEN commits_since_compaction ELSE 0 END,
commits_since_reclaim=CASE WHEN $5 THEN GREATEST(commits_since_reclaim+1,$6) ELSE commits_since_reclaim END
WHERE namespace=$1 AND table_name=$2 AND reclaim_generation=$3 AND reclaim_state='compacting'
AND table_uuid=$7 AND observed_snapshot=$8`,
		a.namespace, cut.table, cut.generation, fmtSnapshot(after.SnapshotID), !noop, fieldValueReclaimThreshold,
		cut.base.TableUUID, fmtSnapshot(cut.base.SnapshotID))
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	return tx.Commit()
}

// CompactFieldValueTable advances one replayable derived-table compaction turn. A
// non-noop keeps the table due so subsequent bounded turns can drain remaining
// small files; a deterministic noop clears it. Errors retain the fence and exact
// base for safe replay rather than allowing a writer to race an unknown commit.
func (a *Admission) CompactFieldValueTable(ctx context.Context, table string, load LoadTableSnapshot,
	executor FieldValueCompactionExecutor, force bool) (FieldValueCompactionResult, error) {
	result := FieldValueCompactionResult{Table: table}
	if load == nil || executor == nil {
		return result, ErrEvidence
	}
	cut, active, err := a.beginFieldValueCompaction(ctx, table, force)
	if err != nil || !active {
		result.Active = active
		if err != nil {
			return result, fmt.Errorf("field-value compaction claim: %w", err)
		}
		return result, nil
	}
	result.Active, result.Generation = true, cut.generation
	base, err := load(ctx, table)
	if err != nil || !validSnapshot(base) || base.TableUUID != cut.base.TableUUID {
		return result, fmt.Errorf("field-value compaction base load: %w", errors.Join(ErrQueryVisibility, err))
	}
	base.SnapshotID = cut.base.SnapshotID
	cut.base.MetadataLocation = base.MetadataLocation
	var outcome MaintenanceOutcome
	err = timeFieldValuePhase(ctx, "field_compaction_execute", func() error {
		var e error
		outcome, e = executor.CompactFieldValue(ctx, table, cut.operation, cut.generation, cut.base)
		return e
	})
	if err != nil {
		if errors.Is(err, errMaintenanceBaseSuperseded) {
			// Indexing commits physical pages before publishing collection coverage.
			// observed_snapshot can therefore lag the head even with no active
			// writer. Rebase only after the executor proves this operation absent;
			// unknown commits retain the old operation for replay. Keep the fence.
			head, loadErr := load(ctx, table)
			if loadErr != nil {
				return result, fmt.Errorf("compaction rebase load: %w", loadErr)
			}
			if rebaseErr := a.rebaseFieldValueCompaction(ctx, cut, head); rebaseErr != nil {
				return result, fmt.Errorf("compaction rebase: %w", rebaseErr)
			}
			return result, errMaintenanceBaseSuperseded // next bounded turn, not a completed compaction
		}
		return result, fmt.Errorf("field-value compaction execution: %w", err)
	}
	result.Outcome = outcome
	after, err := load(ctx, table)
	if err != nil || after.TableUUID != cut.base.TableUUID || after.SnapshotID != outcome.Snapshot {
		return result, fmt.Errorf("field-value compaction result load: %w", errors.Join(ErrQueryVisibility, err))
	}
	if err = a.publishFieldValueCompaction(ctx, cut, after, outcome.Noop); err != nil {
		return result, fmt.Errorf("field-value compaction publish: %w", err)
	}
	return result, nil
}

func (a *Admission) rebaseFieldValueCompaction(ctx context.Context, cut fieldValueCompactionCut, head TableSnapshot) error {
	if !validSnapshot(head) || head.TableUUID != cut.base.TableUUID || head.SnapshotID <= 0 || head.SnapshotID == cut.base.SnapshotID {
		return ErrEvidence
	}
	// No coverage descriptor is advanced here: physical progress is not proof
	// of completed indexing. Incrementing the fence prevents a late old turn
	// from publishing, while Iceberg's exact base CAS prevents its commit.
	r, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards
SET observed_snapshot=$6,reclaim_generation=reclaim_generation+1
WHERE namespace=$1 AND table_name=$2 AND table_uuid=$3 AND observed_snapshot=$4
AND reclaim_generation=$5 AND reclaim_state='compacting'`, a.namespace, cut.table,
		cut.base.TableUUID, fmtSnapshot(cut.base.SnapshotID), cut.generation, fmtSnapshot(head.SnapshotID))
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil || n != 1 {
		return errors.Join(ErrConflict, err)
	}
	return nil
}

var _ FieldValueCompactionExecutor = (*MaintenanceCommand)(nil)

// RunFieldValueCompaction drains due occurrence and posting shards in bounded turns. A failed
// or unknown commit retains the compacting fence and is retried with the same
// operation/base; other shards remain independently readable and writable.
func (a *Admission) RunFieldValueCompaction(ctx context.Context, load LoadTableSnapshot,
	executor FieldValueCompactionExecutor, poll time.Duration, observe func(error)) error {
	if load == nil || executor == nil || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var table string
		err := a.control.QueryRowContext(ctx, `SELECT table_name FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name>$2
AND (reclaim_state='compacting' OR (reclaim_state='idle' AND compaction_due))
ORDER BY table_name LIMIT 1`, a.namespace, cursor).Scan(&table)
		if errors.Is(err, sql.ErrNoRows) {
			cursor, err = "", nil
		} else if err == nil {
			cursor = table
			_, err = a.CompactFieldValueTable(ctx, table, load, executor, false)
		}
		if err != nil && observe != nil {
			observe(err)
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
