package lakerecords

import (
	"context"
	"database/sql"
)

const maintenanceContentVersion = "exact-rewrite-records-v1"

// Called only inside finishMaintenance's collection/job fence, after validating
// the native operation, UUID, direct parent and exact result snapshot. Never
// rewrite extraction coverage or its physical index: a separate source-bound
// alias preserves count/membership proofs and older captured cuts.
func (a *Admission) carryMaintenanceCoverage(ctx context.Context, tx *sql.Tx, j MaintenanceJob, after *TableSnapshot) error {
	if after == nil || after.maintenanceContent != maintenanceContentVersion {
		return nil
	}
	// Record the physical transition even if its index has not published yet.
	// A worker finishing later on that exact base can use it without a rebuild.
	// Prefer a currently published base, otherwise extend the previous certified
	// chain, otherwise start a new chain at this job's immutable base. Incomplete
	// or unrelated extraction coverage is never promoted by this operation.
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_equivalence(namespace,scope,table_uuid,source_snapshot,equivalent_snapshot)
 SELECT c.namespace,c.scope,$3,
 CASE WHEN w.coverage_status='complete' AND w.expected_records=w.indexed_records AND w.source_table_uuid=$3 AND w.source_snapshot=$5 THEN w.source_snapshot
 WHEN e.table_uuid=$3 AND e.equivalent_snapshot=$6 THEN e.source_snapshot ELSE $5 END,$4
 FROM lake_admission.collections c LEFT JOIN lake_admission.field_value_work w USING(namespace,scope)
 LEFT JOIN lake_admission.field_value_equivalence e USING(namespace,scope)
 WHERE c.namespace=$1 AND c.scope=$2
 ON CONFLICT(namespace,scope) DO UPDATE SET table_uuid=excluded.table_uuid,source_snapshot=excluded.source_snapshot,equivalent_snapshot=excluded.equivalent_snapshot`,
		a.namespace, scopeKey(j.Collection), after.TableUUID, after.SnapshotID, fmtSnapshot(j.Base.Snapshot), j.Base.Snapshot)
	return err
}

// Read native evidence outside the completion transaction. A marker from an old
// or different operation cannot authorize inheritance; direct ancestry is still
// required. Custom executors without a native loader remain unqualified.
func (a *Admission) maintenanceIdentityCut(ctx context.Context, j MaintenanceJob, result MaintenanceOutcome) (*TableSnapshot, error) {
	if result.Noop || a.store == nil || a.store.load == nil {
		return nil, nil
	}
	table, err := tableName(j.Collection)
	if err != nil {
		return nil, err
	}
	s, err := a.store.load(ctx, table)
	if err != nil {
		return nil, err
	}
	base := mutationIdentityBase{UUID: j.Base.TableUUID, Snapshot: j.Base.Snapshot, Proven: true}
	if !validSnapshot(s) || s.SnapshotID != result.Snapshot || !s.parentKnown || s.parentSnapshotID != j.Base.Snapshot || !mutationIdentitySuccessor(base, s) || s.maintenanceOperation != j.Operation || s.maintenanceIdentity != "exact-rewrite-identities-v1" {
		return nil, nil
	}
	return &s, nil
}

// The maintenance row/base and collection are already fenced. Commit the new
// proof atomically with job completion so loss of either reply is recoverable.
func (a *Admission) carryMaintenanceIdentity(ctx context.Context, tx *sql.Tx, j MaintenanceJob, after *TableSnapshot) error {
	if after == nil {
		return nil
	}
	scope := scopeKey(j.Collection)
	var totals []byte
	// Identity alone says nothing about field values. Only the native
	// exact-record rewrite certificate can transfer the parent's population
	// and sums, and only to the verified immediate child of this job.
	if after.maintenanceContent == maintenanceContentVersion {
		var live sql.NullInt64
		var parent []byte
		err := tx.QueryRowContext(ctx, `SELECT live_rows, integer_totals FROM lake_admission.record_identity_sources
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5 FOR UPDATE`,
			a.namespace, scope, after.TableUUID, j.Base.Snapshot, mutationIdentityVersion).Scan(&live, &parent)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if live.Valid {
			if t := decodeIntegerTotals(parent, a.namespace, scope, after.TableUUID, j.Base.Snapshot, 0, live.Int64); t != nil {
				t.Snapshot = after.SnapshotID
				totals = t.encode()
			}
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows,integer_totals)
 SELECT $1,$2,$3,$4,$5,(SELECT live_rows FROM lake_admission.record_identity_sources
 WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$6 AND version=$5 AND $8),$9 WHERE
 EXISTS(SELECT 1 FROM lake_admission.record_identity_sources WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$6 AND version=$5)
 OR EXISTS(SELECT 1 FROM lake_admission.projection_artifacts p JOIN lake_admission.projection_artifact_objects o ON o.namespace=p.namespace AND o.location=p.location
 WHERE p.namespace=$1 AND p.scope=$2 AND p.table_uuid=$3 AND p.snapshot_id=$6 AND o.record_identity_validation=$7)
 ON CONFLICT(namespace,scope) DO UPDATE SET table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,version=excluded.version,live_rows=excluded.live_rows,integer_totals=excluded.integer_totals`,
		a.namespace, scope, after.TableUUID, after.SnapshotID, mutationIdentityVersion, j.Base.Snapshot, projectionDisjointIdentityVersion,
		after.maintenanceContent == maintenanceContentVersion, totals)
	return err
}
