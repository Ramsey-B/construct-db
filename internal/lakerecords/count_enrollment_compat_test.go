package lakerecords

import (
	"context"
	"database/sql"
)

// Migration test model of the retired writer admission lock. No writer is
// compiled into the application; this checks interoperability with old binaries.
func (a *Admission) checkLegacyCountEnrollment(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, "count-runtime-enrollment/"+a.namespace); err != nil {
		return err
	}
	var closed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_runtime_enrollment_fences WHERE namespace=$1)`, a.namespace).Scan(&closed); err != nil {
		return err
	}
	if closed {
		return ErrConflict
	}
	return nil
}
