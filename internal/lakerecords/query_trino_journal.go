package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Remote uses deliberately have no local process owner. Only a permanently
// fenced execution with final remote task evidence may release them. These
// tables contain bounded metadata, never record/group payloads or corpus data.
const trinoQueryDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_query_executions (
 namespace TEXT NOT NULL, id TEXT NOT NULL, pin TEXT NOT NULL, origin TEXT NOT NULL,
 binding TEXT NOT NULL, deadline TIMESTAMPTZ NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('active','closing','closed')),
 next_check TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,id)
);
CREATE INDEX IF NOT EXISTS trino_query_recovery ON lake_admission.trino_query_executions(namespace,origin,next_check,id) WHERE state<>'closed';
CREATE TABLE IF NOT EXISTS lake_admission.trino_query_operations (
 namespace TEXT NOT NULL, execution TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 65),
 statement_hash TEXT NOT NULL, query_id TEXT NOT NULL DEFAULT '', registration_uri TEXT NOT NULL DEFAULT '', terminal JSONB,
 PRIMARY KEY(namespace,execution,ordinal),
 FOREIGN KEY(namespace,execution) REFERENCES lake_admission.trino_query_executions(namespace,id)
);
ALTER TABLE lake_admission.trino_query_operations ADD COLUMN IF NOT EXISTS registration_uri TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.trino_query_executions ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ;
ALTER TABLE lake_admission.trino_query_executions ADD COLUMN IF NOT EXISTS retained BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS trino_query_closed ON lake_admission.trino_query_executions(namespace,origin,closed_at,id) WHERE state='closed';`

type trinoQueryUse struct {
	a                        *Admission
	id, pin, origin, binding string
	ordinal                  int
}

func (r *QueryReader) beginTrinoQuery(ctx context.Context, cut QueryCut, origin, binding string) (*trinoQueryUse, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) <= 0 || origin == "" || !countSummaryHexDigest(binding) || !r.protectCuts || cut.reader != r || cut.pin == "" || cut.refresh != nil {
		return nil, ErrQueryCut
	}
	id, err := protectionToken()
	if err != nil {
		return nil, err
	}
	u := &trinoQueryUse{a: r.admission, id: id, pin: cut.pin, origin: origin, binding: binding}
	tx, err := u.a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for _, col := range cutCollections(cut) {
		if _, _, err = u.a.lockQueryScope(ctx, tx, col); err != nil {
			return nil, err
		}
		wire, _ := json.Marshal(cut.tables[col.CollectionID])
		var pin string
		err = tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.query_pins WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND artifact_location IS NOT DISTINCT FROM $5 AND until_at>clock_timestamp() FOR UPDATE`, u.a.namespace, scopeKey(col), cut.pin, string(wire), nullableCutArtifactLocation(cut, col.CollectionID)).Scan(&pin)
		if err != nil {
			return nil, errors.Join(ErrQueryCut, err)
		}
		var n int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2 AND token=$3`, u.a.namespace, scopeKey(col), cut.pin).Scan(&n); err != nil {
			return nil, err
		}
		if n >= maxCutExecutions {
			return nil, ErrBackpressure
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.query_uses(namespace,scope,token,execution,owner) VALUES($1,$2,$3,$4,NULL)`, u.a.namespace, scopeKey(col), cut.pin, id); err != nil {
			return nil, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_query_executions(namespace,id,pin,origin,binding,deadline,state) VALUES($1,$2,$3,$4,$5,clock_timestamp()+$6*interval '1 millisecond','active')`, u.a.namespace, id, cut.pin, origin, binding, max(int64(1), time.Until(deadline).Milliseconds()))
	if err != nil {
		return nil, err
	}
	// An unknown commit remains recoverable by origin/deadline. No remote SQL
	// may start until this transaction is confirmed.
	return u, tx.Commit()
}

func (u *trinoQueryUse) lock(ctx context.Context, tx *sql.Tx) error {
	var id string
	err := tx.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2 AND pin=$3 AND origin=$4 AND binding=$5 AND state='active' AND deadline>clock_timestamp() FOR UPDATE`, u.a.namespace, u.id, u.pin, u.origin, u.binding).Scan(&id)
	if err != nil {
		return errors.Join(ErrQueryCut, err)
	}
	return nil
}

func (u *trinoQueryUse) begin(ctx context.Context, statement string) error {
	if u.ordinal < 0 || u.ordinal > 65 || statement == "" || len(statement) > 1<<20 {
		return ErrQueryPlan
	}
	tx, err := u.a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = u.lock(ctx, tx); err != nil {
		return err
	}
	// No ordinal is ever resubmitted, even after an unknown commit or lost
	// response. Recovery retires the entire attempt instead of replaying SQL.
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_query_operations(namespace,execution,ordinal,statement_hash) VALUES($1,$2,$3,$4)`, u.a.namespace, u.id, u.ordinal, hashString(statement))
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (u *trinoQueryUse) observe(ctx context.Context, registration trino.QueryRegistration) error {
	id := registration.ID
	if id == "" || len(id) > 256 {
		return ErrQueryCut
	}
	tx, err := u.a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = u.lock(ctx, tx); err != nil {
		return err
	}
	if len(registration.URI) > 4096 {
		return ErrQueryCut
	}
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.trino_query_operations SET query_id=$4,registration_uri=$5 WHERE namespace=$1 AND execution=$2 AND ordinal=$3 AND query_id=''`, u.a.namespace, u.id, u.ordinal, id, registration.URI)
	if err = trinoQueryAffected(res, err); err != nil {
		return err
	}
	return tx.Commit()
}

func trinoQueryAffected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrQueryCut
	}
	return nil
}

// Fence before any remote lookup, including cancellation. A delayed qualified
// POST can only register; its observer now fails before the dispatch GET.
func (a *Admission) retireTrinoQuery(ctx context.Context, origin, id string, terminal trino.RegisteredTerminalLookup) error {
	res, err := a.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET state=CASE WHEN state='active' THEN 'closing' ELSE state END WHERE namespace=$1 AND id=$2 AND origin=$3`, a.namespace, id, origin)
	if err = trinoQueryAffected(res, err); err != nil {
		return err
	}
	rows, err := a.control.QueryContext(ctx, `SELECT ordinal,query_id,registration_uri,terminal FROM lake_admission.trino_query_operations WHERE namespace=$1 AND execution=$2 ORDER BY ordinal`, a.namespace, id)
	if err != nil {
		return err
	}
	type operation struct {
		ordinal int
		id      string
		uri     string
		proof   []byte
	}
	var ops []operation
	for rows.Next() {
		var op operation
		if err = rows.Scan(&op.ordinal, &op.id, &op.uri, &op.proof); err != nil {
			rows.Close()
			return err
		}
		if op.ordinal != len(ops) || len(ops) >= 66 || len(op.proof) > 4096 {
			rows.Close()
			return ErrEvidence
		}
		ops = append(ops, op)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, op := range ops {
		if op.id == "" {
			continue
		} // Only the concrete qualified client can enroll.
		var proof trino.TerminalQuery
		if len(op.proof) > 0 {
			if json.Unmarshal(op.proof, &proof) != nil || !proof.Valid(op.id) {
				return ErrEvidence
			}
			continue
		}
		if terminal == nil {
			return ErrQueryCut
		}
		proof, err = terminal(ctx, trino.QueryRegistration{ID: op.id, URI: op.uri})
		if err != nil {
			return err
		}
		if !proof.Valid(op.id) {
			return ErrQueryCut
		}
		wire, _ := json.Marshal(proof)
		res, err = a.control.ExecContext(ctx, `UPDATE lake_admission.trino_query_operations SET terminal=$5::jsonb WHERE namespace=$1 AND execution=$2 AND ordinal=$3 AND query_id=$4`, a.namespace, id, op.ordinal, op.id, wire)
		if err = trinoQueryAffected(res, err); err != nil {
			return err
		}
	}
	// State cannot return to active; no observer/intent can race the release.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var pin, state string
	if err = tx.QueryRowContext(ctx, `SELECT pin,state FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2 AND origin=$3 FOR UPDATE`, a.namespace, id, origin).Scan(&pin, &state); err != nil {
		return err
	}
	if state == "closed" {
		return nil
	}
	if state != "closing" {
		return ErrQueryCut
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND token=$2 AND execution=$3 AND owner IS NULL`, a.namespace, pin, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET state='closed',closed_at=clock_timestamp() WHERE namespace=$1 AND id=$2`, a.namespace, id); err != nil {
		return err
	}
	return tx.Commit()
}

// Reclaim only proved-closed journals, after a diagnostic grace period. Unknown
// remote executions and their capabilities are never TTL-garbage-collected.
// The bounded parent locks serialize with late observers and other sweepers;
// operation rows are bounded by the per-execution statement ceiling.
func (r *TrinoQueryReader) pruneClosed(ctx context.Context, limit int) error {
	if limit < 1 || limit > 128 {
		return ErrQueryPlan
	}
	a := r.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id FROM lake_admission.trino_query_executions WHERE namespace=$1 AND origin=$2 AND state='closed' AND NOT retained AND closed_at<clock_timestamp()-interval '1 hour' ORDER BY closed_at,id LIMIT $3 FOR UPDATE SKIP LOCKED`, a.namespace, r.origin, limit)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, id := range ids {
		// Defense in depth: do not discard evidence if an inconsistent source
		// hold is still present. Normal retirement deleted holds atomically.
		var held bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.query_uses WHERE namespace=$1 AND token=(SELECT pin FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2) AND execution=$2)`, a.namespace, id).Scan(&held); err != nil {
			return err
		}
		if held {
			return ErrEvidence
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.trino_query_operations WHERE namespace=$1 AND execution=$2`, a.namespace, id); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2 AND state='closed'`, a.namespace, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}
