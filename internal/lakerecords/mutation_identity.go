package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"math"
)

const mutationIdentityVersion = "verified-merge-lineage-v1"

// One current proof and at most one in-flight base per collection, not a history
// or per-record index. Prepared roots retain their own snapshot-bound proof.
const mutationIdentityDDL = `CREATE TABLE IF NOT EXISTS lake_admission.record_identity_sources (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, table_uuid TEXT NOT NULL,
 snapshot_id BIGINT NOT NULL CHECK(snapshot_id>0), version TEXT NOT NULL,
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.record_identity_writes (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, batch BIGINT NOT NULL,
 table_uuid TEXT NOT NULL, snapshot_id BIGINT NOT NULL CHECK(snapshot_id>=0), proven BOOLEAN NOT NULL,
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
ALTER TABLE lake_admission.bulk_imports ADD COLUMN IF NOT EXISTS identity_uuid TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.bulk_imports ADD COLUMN IF NOT EXISTS identity_snapshot BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.bulk_imports ADD COLUMN IF NOT EXISTS identity_rows BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.bulk_imports ADD COLUMN IF NOT EXISTS identity_version TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.bulk_imports ADD COLUMN IF NOT EXISTS head_partitions INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.bulk_import_segments ADD COLUMN IF NOT EXISTS native_path TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.record_identity_writes ADD COLUMN IF NOT EXISTS metadata_location TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.record_identity_writes ADD COLUMN IF NOT EXISTS last_sequence BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.record_identity_sources ADD COLUMN IF NOT EXISTS live_rows BIGINT CHECK(live_rows>=0);
ALTER TABLE lake_admission.record_identity_writes ADD COLUMN IF NOT EXISTS base_live_rows BIGINT CHECK(base_live_rows>=0);
ALTER TABLE lake_admission.record_identity_writes ADD COLUMN IF NOT EXISTS result_live_rows BIGINT CHECK(result_live_rows>=0);
ALTER TABLE lake_admission.record_identity_sources ADD COLUMN IF NOT EXISTS integer_totals BYTEA;
ALTER TABLE lake_admission.record_identity_writes ADD COLUMN IF NOT EXISTS result_integer_totals BYTEA;`

type mutationIdentityBase struct {
	UUID         string
	Snapshot     int64
	Proven       bool
	Metadata     string
	LastSequence int64
	LiveRows     sql.NullInt64
}

// Persist the parent before DML. A retry after a lost successful commit must not
// recapture its own result as the base. Never hold control locks over lake I/O.
func (a *Admission) beginMutationIdentity(ctx context.Context, w admissionWork) (*mutationIdentityBase, error) {
	if a.store.load == nil {
		return nil, nil // Isolated non-catalog adapters cannot establish lineage.
	}
	var b mutationIdentityBase
	var batch int64
	const load = `SELECT batch,table_uuid,snapshot_id,proven,metadata_location,last_sequence,base_live_rows FROM lake_admission.record_identity_writes WHERE namespace=$1 AND scope=$2`
	err := a.control.QueryRowContext(ctx, load, a.namespace, w.scope).Scan(&batch, &b.UUID, &b.Snapshot, &b.Proven, &b.Metadata, &b.LastSequence, &b.LiveRows)
	if err == nil {
		if batch != w.batch {
			return nil, ErrConflict
		}
		return &b, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	table, err := tableName(w.collection)
	if err != nil {
		return nil, err
	}
	base, err := a.store.load(ctx, table)
	if err != nil {
		return nil, err
	}
	if !validSnapshot(base) {
		return nil, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = a.lockIdentityBatch(ctx, tx, w); err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_writes(namespace,scope,batch,table_uuid,snapshot_id,proven,metadata_location,last_sequence,base_live_rows)
SELECT $1,$2,$3,$4,$5,($5::bigint=0 OR EXISTS(SELECT 1 FROM lake_admission.record_identity_sources WHERE namespace=$1 AND scope=$2 AND table_uuid=$4 AND snapshot_id=$5 AND version=$6)
 OR EXISTS(SELECT 1 FROM lake_admission.projection_artifacts p JOIN lake_admission.projection_artifact_objects o ON o.namespace=p.namespace AND o.location=p.location WHERE p.namespace=$1 AND p.scope=$2 AND p.table_uuid=$4 AND p.snapshot_id=$5 AND o.record_identity_validation=$7)),$8,$9,
 CASE WHEN $5::bigint=0 THEN 0 ELSE (SELECT s.live_rows FROM lake_admission.record_identity_sources s
 WHERE s.namespace=$1 AND s.scope=$2 AND s.table_uuid=$4 AND s.snapshot_id=$5 AND s.version=$6) END
ON CONFLICT DO NOTHING`, a.namespace, w.scope, w.batch, base.TableUUID, base.SnapshotID, mutationIdentityVersion, projectionDisjointIdentityVersion, base.MetadataLocation, base.lastSequence)
	if err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, load, a.namespace, w.scope).Scan(&batch, &b.UUID, &b.Snapshot, &b.Proven, &b.Metadata, &b.LastSequence, &b.LiveRows)
	if err != nil {
		return nil, err
	}
	if batch != w.batch {
		return nil, ErrConflict
	}
	return &b, tx.Commit()
}

func (a *Admission) lockIdentityBatch(ctx context.Context, tx *sql.Tx, w admissionWork) error {
	var batch sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT active_batch FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, w.scope).Scan(&batch); err != nil {
		return err
	}
	if !batch.Valid || batch.Int64 != w.batch {
		return ErrConflict
	}
	return nil
}

// Store the delta from the same verified pre-DML heads used by MERGE. A lost
// native reply must reuse this count; a replay cannot observe those old heads.
func (a *Admission) saveMutationPopulation(ctx context.Context, w admissionWork, base mutationIdentityBase, delta int64, heads map[string]Record, changed []Mutation) error {
	if !base.Proven || !base.LiveRows.Valid || delta < -MaxBatchRecords || delta > MaxBatchRecords ||
		(delta > 0 && base.LiveRows.Int64 > math.MaxInt64-delta) || base.LiveRows.Int64+delta < 0 {
		return ErrEvidence
	}
	rows := base.LiveRows.Int64 + delta
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockIdentityBatch(ctx, tx, w); err != nil {
		return err
	}
	var totals, parent []byte
	err = tx.QueryRowContext(ctx, `SELECT integer_totals FROM lake_admission.record_identity_sources
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5 AND live_rows=$6`, a.namespace, w.scope, base.UUID, base.Snapshot, mutationIdentityVersion, base.LiveRows.Int64).Scan(&parent)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	t := decodeIntegerTotals(parent, a.namespace, w.scope, base.UUID, base.Snapshot, 0, base.LiveRows.Int64)
	if t == nil && len(parent) == 0 {
		t, err = a.publishedParentTotals(ctx, tx, w.scope, base)
		if err != nil {
			return err
		}
		if t != nil {
			publicationPhase(ctx, "totals.recovered_parent", len(changed))()
		}
	}
	if t != nil {
		totals = t.advance(ctx, w.batch, rows, heads, changed)
	} else if len(parent) == 0 {
		publicationPhase(ctx, "totals.no_parent", len(changed))()
	} else {
		publicationPhase(ctx, "totals.parent_invalid", len(changed))()
	}
	updated, err := tx.ExecContext(ctx, `UPDATE lake_admission.record_identity_writes SET result_live_rows=$6,
 result_integer_totals=CASE WHEN result_live_rows IS NULL THEN $8 ELSE result_integer_totals END
WHERE namespace=$1 AND scope=$2 AND batch=$3 AND table_uuid=$4 AND snapshot_id=$5
AND base_live_rows=$7 AND (result_live_rows IS NULL OR result_live_rows=$6)`,
		a.namespace, w.scope, w.batch, base.UUID, base.Snapshot, rows, base.LiveRows.Int64, totals)
	if err != nil {
		return err
	}
	if n, err := updated.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrConflict, err)
	}
	return tx.Commit()
}

func (a *Admission) finishMutationIdentity(ctx context.Context, w admissionWork, base *mutationIdentityBase, changed []Mutation, verified *TableSnapshot) error {
	if base == nil || !base.Proven {
		return nil
	}
	if verified == nil {
		// All-replayed batches return before Store's post-commit verifier. Recovery
		// verifies only the bounded affected IDs against one fresh immutable cut.
		table, err := tableName(w.collection)
		if err != nil {
			return err
		}
		after, err := a.store.load(ctx, table)
		if err != nil {
			return err
		}
		if !mutationIdentitySuccessor(*base, after) {
			return nil
		}
		db, release, err := a.store.publicationDB(ctx, false)
		if err != nil {
			return err
		}
		defer release()
		heads, err := readMutationHeads(ctx, db, "iceberg_scan(?,snapshot_from_id:=?)", []any{after.MetadataLocation, after.SnapshotID}, w.collection, changed)
		if err != nil {
			return err
		}
		for _, m := range changed {
			if !replay(heads[m.Key.RecordID], m) {
				return ErrEvidence
			}
		}
		verified = &after
	}
	if !mutationIdentitySuccessor(*base, *verified) {
		return nil
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockIdentityBatch(ctx, tx, w); err != nil {
		return err
	}
	totals, err := a.pendingIntegerTotals(ctx, tx, w, *base, verified.SnapshotID)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows,integer_totals)
 VALUES($1,$2,$3,$4,$5,(SELECT result_live_rows FROM lake_admission.record_identity_writes
 WHERE namespace=$1 AND scope=$2 AND batch=$6 AND table_uuid=$3 AND snapshot_id=$7),$8)
ON CONFLICT(namespace,scope) DO UPDATE SET table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,version=excluded.version,
integer_totals=CASE WHEN record_identity_sources.table_uuid=excluded.table_uuid AND record_identity_sources.snapshot_id=excluded.snapshot_id
 THEN record_identity_sources.integer_totals ELSE excluded.integer_totals END,
live_rows=CASE WHEN record_identity_sources.table_uuid=excluded.table_uuid AND record_identity_sources.snapshot_id=excluded.snapshot_id
 THEN COALESCE(excluded.live_rows,record_identity_sources.live_rows) ELSE excluded.live_rows END`,
		a.namespace, w.scope, verified.TableUUID, verified.SnapshotID, mutationIdentityVersion, w.batch, base.Snapshot, totals)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func mutationIdentitySuccessor(base mutationIdentityBase, after TableSnapshot) bool {
	if !base.Proven || base.UUID != after.TableUUID || after.SnapshotID <= 0 || after.SnapshotID == base.Snapshot || !after.parentKnown {
		return false
	}
	if after.parentSnapshotID == base.Snapshot {
		return true
	}
	// DuckDB can represent mixed UPDATE+INSERT MERGE with two snapshots in ONE
	// atomic metadata commit. Accept only new consecutive native sequences in
	// the immediate successor metadata file, not an arbitrary ancestry walk.
	return base.Metadata != "" && after.previousMetadataLocation == base.Metadata && after.MetadataLocation != base.Metadata &&
		after.parentParentKnown && after.parentParentSnapshotID == base.Snapshot && after.parentSnapshotID != after.SnapshotID &&
		base.LastSequence >= 0 && after.parentSequence > base.LastSequence && after.parentSequence-base.LastSequence == 1 &&
		after.snapshotSequence > after.parentSequence && after.snapshotSequence-after.parentSequence == 1 && after.lastSequence == after.snapshotSequence
}
