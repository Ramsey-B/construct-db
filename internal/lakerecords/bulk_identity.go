package lakerecords

import (
	"context"
	"database/sql"
)

const bulkIdentityVersion = "verified-bulk-prefix-v1"

// LoadBulkPlan has proved strict ID ordering and deterministic partition
// ownership across the whole immutable plan. Exact native append verification
// therefore extends a disjoint prefix, not merely an arbitrary unique table.
// This runs in the same transaction as the segment checkpoints; one tuple per
// import tracks the prefix, including on commit-response-loss recovery.
func (a *Admission) checkpointBulkIdentity(ctx context.Context, tx *sql.Tx, scope, importID, digest string, beforeRows, addedRows int64, after *TableSnapshot) error {
	var uuid, version, state string
	var snapshot, rows int64
	err := tx.QueryRowContext(ctx, `SELECT identity_uuid,identity_snapshot,identity_rows,identity_version,state FROM lake_admission.bulk_imports
 WHERE namespace=$1 AND scope=$2 AND import_id=$3 AND manifest_digest=$4 FOR UPDATE`, a.namespace, scope, importID, digest).Scan(&uuid, &snapshot, &rows, &version, &state)
	if err != nil {
		return err
	}
	if state != "publishing" {
		return ErrConflict
	}
	proven := after != nil && validSnapshot(*after) && after.SnapshotID > 0 && after.parentKnown && after.parentSnapshotID != after.SnapshotID
	if beforeRows == 0 {
		proven = proven && after.parentSnapshotID == 0
	} else {
		proven = proven && version == bulkIdentityVersion && uuid == after.TableUUID && rows == beforeRows && snapshot == after.parentSnapshotID
	}
	if !proven {
		// A pre-upgrade prefix or nonnative adapter stays readable but unknown.
		uuid, snapshot, rows, version = "", 0, 0, ""
	} else {
		uuid, snapshot, rows, version = after.TableUUID, after.SnapshotID, beforeRows+addedRows, bulkIdentityVersion
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.bulk_imports SET identity_uuid=$5,identity_snapshot=$6,identity_rows=$7,identity_version=$8
 WHERE namespace=$1 AND scope=$2 AND import_id=$3 AND manifest_digest=$4`, a.namespace, scope, importID, digest, uuid, snapshot, rows, version)
	return err
}
