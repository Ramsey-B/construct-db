package lakerecords

import (
	"context"
	"database/sql"
	"encoding/hex"
)

// Shared by lightweight, Trino and historical-source readers. These helpers
// must not depend on the superseded distributed task implementation.
type countSourceRowQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func countSummaryHexDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	var decoded [32]byte
	_, err := hex.Decode(decoded[:], []byte(value))
	return err == nil
}

func (a *Admission) countSourceEpoch(ctx context.Context, q countSourceRowQuery, tenant string, lock string) (int64, error) {
	var epoch int64
	err := q.QueryRowContext(ctx, `SELECT revision FROM lake_admission.count_summary_source_epochs WHERE namespace=$1 AND tenant=$2 `+lock, a.namespace, tenant).Scan(&epoch)
	return epoch, err
}

// Short per-table metadata fence. Never held across engine or bucket IO.
func (a *Admission) lockCountSummaryLifecycle(ctx context.Context, tx *sql.Tx, values, fields string, exclusive bool) error {
	if fields < values {
		values, fields = fields, values
	}
	query := `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`
	if exclusive {
		query = `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`
	}
	for i, name := range []string{values, fields} {
		if i == 1 && values == fields {
			continue
		}
		if _, err := tx.ExecContext(ctx, query, "count-summary-lifecycle/"+a.namespace+"/"+name); err != nil {
			return err
		}
	}
	return nil
}

func (a *Admission) checkCountSummaryTablesLive(ctx context.Context, tx *sql.Tx, values, fields string) error {
	var retired bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_retired_tables WHERE namespace=$1 AND table_name IN ($2,$3))`, a.namespace, values, fields).Scan(&retired); err != nil {
		return err
	}
	if retired {
		return ErrConflict
	}
	return nil
}
