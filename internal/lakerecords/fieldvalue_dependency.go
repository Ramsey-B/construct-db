package lakerecords

import (
	"context"
	"errors"
	"time"

	"jsonstorage/internal/schemacatalog"
)

// Release after a failed schema lookup without losing a concurrent publication.
// The claim captured an epoch. Both this UPDATE and FinishRefresh serialize on
// the same work row: publication either wakes an already waiting retry, or the
// changed epoch prevents that retry from going to sleep. Leases/attempts and
// immutable job pins are unchanged; readiness never authorizes derived output.
func (a *Admission) releaseFieldValueFailure(ctx context.Context, work fieldValueWork, cause error) error {
	if !errors.Is(cause, schemacatalog.ErrNotFound) && !errors.Is(cause, schemacatalog.ErrNotReady) {
		return a.releaseFieldValueWork(ctx, work, fieldValueRetryDelay(cause))
	}
	return a.waitForFieldSchema(ctx, work, time.Minute)
}

// The claim's epoch closes the race between observing pending public work
// and parking. The timeout allows independent recovery if publication stalls.
func (a *Admission) waitForFieldSchema(ctx context.Context, work fieldValueWork, fallback time.Duration) error {
	if work.Scope == "" || work.Generation < 1 || work.Attempt < 1 || work.SchemaReadyEpoch < 0 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET lease_until='-infinity',schema_waiting=(schema_ready_epoch=$5),
ready_at=CASE WHEN schema_ready_epoch>$5 THEN clock_timestamp() ELSE clock_timestamp()+$6::bigint*interval '1 microsecond' END
WHERE namespace=$1 AND scope=$2 AND requested>=$3 AND attempt=$4
AND lease_until>clock_timestamp() AND schema_ready_epoch>=$5`, a.namespace, work.Scope, work.Generation, work.Attempt, work.SchemaReadyEpoch, fallback.Microseconds())
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrConflict, err)
	}
	return nil
}
