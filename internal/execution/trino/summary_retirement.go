package trino

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type TerminalQueryLookup func(context.Context, string) (TerminalQuery, error)

// QuiesceSummaryJob permanently fences this job before checking unresolved
// operations. At most six operations are read; no engine IO occurs under a SQL
// lock. Completed receipts are retained. Unqualified unknown IDs and missing
// terminal history remain protected; qualified undispatched intents can quiesce.
// This authorizes source-use release by the owning admission, NOT output deletion.
func QuiesceSummaryJob(ctx context.Context, db *sql.DB, namespace, id string, terminal TerminalQueryLookup) error {
	if db == nil || namespace == "" || !hexProof(id) {
		return ErrSummaryFence
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET retirement='retiring',fence=fence+1,lease_until='-infinity' WHERE namespace=$1 AND id=$2 AND retirement='active'`, namespace, id); err != nil {
		return err
	}
	var state string
	var safe bool
	if err := db.QueryRowContext(ctx, `SELECT retirement,retirement_safe FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2`, namespace, id).Scan(&state, &safe); err != nil {
		return err
	}
	if state == "quiescent" {
		return nil
	}
	if state != "retiring" {
		return ErrSummaryFence
	}
	rows, err := db.QueryContext(ctx, `SELECT ordinal,query_id,result,terminal,queued_registration FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 ORDER BY ordinal`, namespace, id)
	if err != nil {
		return err
	}
	type operation struct {
		ordinal          int
		id               string
		result, terminal []byte
		queued           bool
	}
	var ops []operation
	for rows.Next() {
		var o operation
		if err = rows.Scan(&o.ordinal, &o.id, &o.result, &o.terminal, &o.queued); err != nil {
			rows.Close()
			return err
		}
		if o.ordinal != len(ops) || len(o.result) > 65536 || len(o.terminal) > 4096 {
			rows.Close()
			return ErrSummaryFence
		}
		ops = append(ops, o)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	// Earlier journal versions could replay a SELECT under its first query ID.
	// Their persisted operations cannot prove that every reader was recorded.
	if !safe && len(ops) != 0 {
		return ErrSummaryUnknown
	}
	for _, o := range ops {
		if len(o.result) > 0 {
			continue
		} // durable successful/reconciled operation
		if o.id == "" {
			if o.queued {
				// Qualified POST cannot dispatch. Retirement fenced observation
				// above, so even a delayed sender cannot obtain permission for
				// the first continuation GET. No engine/history lookup needed.
				continue
			}
			return ErrSummaryUnknown
		}
		var proof TerminalQuery
		if len(o.terminal) > 0 {
			if json.Unmarshal(o.terminal, &proof) != nil || !proof.Valid(o.id) {
				return ErrSummaryFence
			}
			continue
		}
		if terminal == nil {
			return ErrSummaryUnknown
		}
		proof, err = terminal(ctx, o.id)
		if err != nil {
			return err
		}
		if !proof.Valid(o.id) {
			return ErrSummaryUnknown
		}
		wire, _ := json.Marshal(proof)
		// The retired fence prevents any writer from changing this operation.
		r, e := db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_operations SET terminal=$5::jsonb WHERE namespace=$1 AND job=$2 AND ordinal=$3 AND query_id=$4 AND result IS NULL`, namespace, id, o.ordinal, o.id, wire)
		if e = journalAffected(r, e); e != nil {
			return e
		}
	}
	r, err := db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET retirement='quiescent' WHERE namespace=$1 AND id=$2 AND retirement IN ('retiring','quiescent')`, namespace, id)
	return journalAffected(r, err)
}
