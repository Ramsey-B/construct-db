package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
)

// A single durable slot per tenant serializes native registration with
// retirement. A lease may change who resumes a request, never what it does.
// No control lock is held during catalog or object-store IO.
type rangeOperation struct {
	kind, checksum string
	payload        []byte
	cursor         int
}

func rangeChecksum(namespace, tenant, kind string, wire []byte) string {
	return hashString(namespace + "\x00" + tenant + "\x00" + kind + "\x00" + string(wire))
}

func (a *Admission) rangeOwner(ctx context.Context, tx *sql.Tx, work membershipProjectionWork) error {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT lease_until>clock_timestamp() FROM lake_admission.count_summary_projection_work
 WHERE namespace=$1 AND tenant=$2 AND attempt=$3 FOR UPDATE`, a.namespace, work.Tenant, work.Attempt).Scan(&active)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !active {
		return ErrConflict
	}
	return err
}

func (a *Admission) saveRangeOperation(ctx context.Context, work membershipProjectionWork, kind string, request any, checkpoint *digestManifest) (rangeOperation, error) {
	var op rangeOperation
	wire, err := json.Marshal(request)
	if err != nil || len(wire) > 4<<20 {
		return op, errors.Join(err, ErrQueryBudget)
	}
	op = rangeOperation{kind: kind, payload: wire, checksum: rangeChecksum(a.namespace, work.Tenant, kind, wire)}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return op, err
	}
	defer tx.Rollback()
	if kind == "expire" {
		// Match the publication lock order. A standalone membership owner
		// must resolve its native commit and release the lease first.
		var idle bool
		if err = tx.QueryRowContext(ctx, `SELECT pending_publication IS NULL AND build_state IS NULL AND lease_until<=clock_timestamp()
 FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2 FOR UPDATE`, a.namespace, work.Tenant).Scan(&idle); err != nil {
			return op, err
		}
		if !idle {
			return op, ErrBackpressure
		}
	}
	if err = a.rangeOwner(ctx, tx, work); err != nil {
		return op, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.digest_range_operations(namespace,tenant,kind,payload,checksum)
 VALUES($1,$2,$3,$4,$5)`, a.namespace, work.Tenant, kind, wire, op.checksum); err != nil {
		return op, err
	}
	if checkpoint != nil {
		if err = a.writeRangeCheckpoint(ctx, tx, work, *checkpoint); err != nil {
			return op, err
		}
	}
	return op, tx.Commit()
}

// Checkpoint only verified ranges. A timeout repeats exactly the same
// version IDs. A superseded worker cannot clear its successor's request.
func (a *Admission) advanceRangeOperation(ctx context.Context, work membershipProjectionWork, op *rangeOperation, kind string, cursor int) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.rangeOwner(ctx, tx, work); err != nil {
		return err
	}
	const match = ` WHERE namespace=$1 AND tenant=$2 AND kind=$3 AND checksum=$4 AND cursor_position=$5`
	args := []any{a.namespace, work.Tenant, op.kind, op.checksum, op.cursor}
	q := "DELETE FROM lake_admission.digest_range_operations" + match
	sum := rangeChecksum(a.namespace, work.Tenant, kind, op.payload)
	if kind != "" {
		q = "UPDATE lake_admission.digest_range_operations SET kind=$6,checksum=$7,cursor_position=$8" + match
		args = append(args, kind, sum, cursor)
	}
	result, err := tx.ExecContext(ctx, q, args...)
	if err != nil {
		return err
	}
	if n, e := result.RowsAffected(); e != nil || n != 1 {
		return errors.Join(ErrConflict, e)
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	op.kind, op.cursor, op.checksum = kind, cursor, sum
	return nil
}

func (w *CountSummaryProjectionWorker) resumeRangeOperation(ctx context.Context, work membershipProjectionWork) error {
	a := w.admission
	var op rangeOperation
	err := a.control.QueryRowContext(ctx, `SELECT o.kind,o.payload,o.checksum,o.cursor_position
 FROM lake_admission.digest_range_operations o JOIN lake_admission.count_summary_projection_work w USING(namespace,tenant)
 WHERE o.namespace=$1 AND o.tenant=$2 AND w.attempt=$3 AND w.lease_until>clock_timestamp()`, a.namespace, work.Tenant, work.Attempt).Scan(&op.kind, &op.payload, &op.checksum, &op.cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(op.payload) > 4<<20 || op.checksum != rangeChecksum(a.namespace, work.Tenant, op.kind, op.payload) {
		return ErrEvidence
	}
	switch op.kind {
	case "register":
		var q bulkRegisterRequest
		if json.Unmarshal(op.payload, &q) != nil || q.Mode != "replace_owned" || !slices.Contains(digestTables(a.namespace, work.Tenant), q.Table) {
			return ErrEvidence
		}
		if _, err = w.membership.owned(ctx, q); err != nil {
			return err
		}
		return a.advanceRangeOperation(ctx, work, &op, "", 0)
	case "expire", "delete":
		return w.finishRangeCleanup(ctx, work, op)
	case "stats":
		return w.finishRangeStats(ctx, work, op)
	default:
		return ErrEvidence
	}
}

func digestTables(namespace, tenant string) []string {
	v, f, _ := countSummaryProjectionTables(namespace, tenant)
	m, _ := membershipProjectionTable(namespace, tenant)
	return []string{v, f, m}
}

func (w *CountSummaryProjectionWorker) registerRangePage(ctx context.Context, work membershipProjectionWork, q bulkRegisterRequest) (int64, error) {
	op, err := w.admission.saveRangeOperation(ctx, work, "register", q, nil)
	if err != nil {
		return 0, err
	}
	id, err := w.membership.owned(ctx, q)
	if err != nil {
		return 0, err
	}
	return id, w.admission.advanceRangeOperation(ctx, work, &op, "", 0)
}
