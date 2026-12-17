package lakerecords

import (
	"context"
	"database/sql"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

// One current binding per collection, committed only by fenced maintenance
// completion after exact content verification. An intervening mutation/UUID
// change starts a new chain; no ordering assumption about native IDs is made.
func (a *Admission) carrySchemaContent(ctx context.Context, tx *sql.Tx, j MaintenanceJob, after *TableSnapshot) error {
	if after == nil || after.maintenanceContent != maintenanceContentVersion {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.schema_content_sources
(namespace,scope,table_uuid,snapshot_id,content_snapshot_id) VALUES($1,$2,$3,$4,$5)
ON CONFLICT(namespace,scope) DO UPDATE SET table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,
content_snapshot_id=CASE WHEN schema_content_sources.table_uuid=excluded.table_uuid
AND schema_content_sources.snapshot_id=$5 THEN schema_content_sources.content_snapshot_id ELSE $5 END`,
		a.namespace, scopeKey(j.Collection), after.TableUUID, after.SnapshotID, j.Base.Snapshot)
	return err
}

func (r *QueryReader) bindSchemaContent(ctx context.Context, c jsonprofile.Collection, snapshot *TableSnapshot) error {
	snapshot.SchemaSnapshotID = 0
	if r.admission == nil || r.admission.control == nil || snapshot.SnapshotID == 0 {
		return nil
	}
	var content int64
	err := r.admission.control.QueryRowContext(ctx, `SELECT content_snapshot_id FROM lake_admission.schema_content_sources
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4`,
		r.admission.namespace, scopeKey(c), snapshot.TableUUID, snapshot.SnapshotID).Scan(&content)
	if errors.Is(err, sql.ErrNoRows) {
		// The native rewrite may commit before its control completion. Bind that
		// narrow gap only to the still-active, exact operation and direct parent;
		// otherwise a worker could publish an accidental intermediate identity.
		if snapshot.maintenanceContent != maintenanceContentVersion || snapshot.maintenanceIdentity != "exact-rewrite-identities-v1" || !snapshot.parentKnown {
			return nil
		}
		var generation, base int64
		var uuid string
		err = r.admission.control.QueryRowContext(ctx, `SELECT m.generation,m.table_uuid,m.snapshot,
COALESCE(s.content_snapshot_id,m.snapshot)
FROM lake_admission.maintenance m LEFT JOIN lake_admission.schema_content_sources s
ON s.namespace=m.namespace AND s.scope=m.scope AND s.table_uuid=m.table_uuid AND s.snapshot_id=m.snapshot
WHERE m.namespace=$1 AND m.scope=$2 AND m.active AND NOT m.complete`,
			r.admission.namespace, scopeKey(c)).Scan(&generation, &uuid, &base, &content)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if snapshot.maintenanceOperation != maintenanceOperation(r.admission.namespace, scopeKey(c), generation) ||
			snapshot.parentSnapshotID != base || !mutationIdentitySuccessor(mutationIdentityBase{UUID: uuid, Snapshot: base, Proven: true}, *snapshot) {
			return nil
		}
	}
	if err != nil {
		return err
	}
	if content <= 0 {
		return ErrEvidence
	}
	snapshot.SchemaSnapshotID = content
	return nil
}
