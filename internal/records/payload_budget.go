package records

import (
	"context"
	"database/sql"
	"math"
)

// Count canonical resident, nontombstone revision payloads once, including
// history and published-but-not-evicted copies. This is not a disk quota.
// Per-revision contributions let retention account without binding raw JSON.
func (s *Store) initPayloadBudget(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `ALTER TABLE revisions ADD COLUMN IF NOT EXISTS resident_payload_bytes BIGINT;
CREATE TABLE IF NOT EXISTS payload_budget(singleton INTEGER PRIMARY KEY CHECK(singleton=1),used_bytes BIGINT NOT NULL CHECK(used_bytes>=0));`); err != nil {
		return err
	}
	var initialized bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM payload_budget WHERE singleton=1)").Scan(&initialized); err != nil {
		return err
	}
	if !initialized {
		// One atomic metadata migration, including already-cold databases. A
		// crash cannot publish a partial counter. Only initialization scans all
		// contributions; ordinary reservations read/update the singleton row.
		if _, err = tx.ExecContext(ctx, `UPDATE revisions SET resident_payload_bytes=CASE WHEN deleted OR data IS NULL THEN 0 ELSE payload_bytes END;
INSERT INTO payload_budget SELECT 1,coalesce(sum(resident_payload_bytes),0) FROM revisions;`); err != nil {
			return err
		}
	}
	var invalid bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM revisions WHERE resident_payload_bytes IS NULL OR resident_payload_bytes<0)
 OR NOT EXISTS(SELECT 1 FROM payload_budget WHERE singleton=1 AND used_bytes>=0)`).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return problem("payload_accounting_invalid", "local payload accounting is incomplete")
	}
	return tx.Commit()
}

func changePayloadBudget(ctx context.Context, tx *sql.Tx, delta, limit int64) error {
	var used int64
	if err := tx.QueryRowContext(ctx, "SELECT used_bytes FROM payload_budget WHERE singleton=1").Scan(&used); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return problem("payload_accounting_invalid", "local payload counter is unavailable")
	}
	if used < 0 || delta == math.MinInt64 || delta < 0 && -delta > used || delta > 0 && used > math.MaxInt64-delta {
		return problem("payload_accounting_invalid", "local payload counter would underflow or overflow")
	}
	if delta > 0 && limit > 0 && (used > limit || delta > limit-used) {
		return problem("storage_backpressure", "local resident payload limit exceeded; retry after eviction or retention, or raise LOCAL_PAYLOAD_MAX_BYTES")
	}
	_, err := tx.ExecContext(ctx, "UPDATE payload_budget SET used_bytes=? WHERE singleton=1", used+delta)
	return err
}

// where/args come only from fixed internal eviction and retention predicates.
func releasePayloadBudget(ctx context.Context, tx *sql.Tx, where string, args ...any) error {
	var bytes, invalid int64
	if err := tx.QueryRowContext(ctx, `SELECT coalesce(sum(resident_payload_bytes),0),count(*) FILTER(WHERE resident_payload_bytes IS NULL OR resident_payload_bytes<0) FROM revisions WHERE `+where, args...).Scan(&bytes, &invalid); err != nil {
		return err
	}
	if invalid != 0 {
		return problem("payload_accounting_invalid", "local payload contributions are incomplete")
	}
	return changePayloadBudget(ctx, tx, -bytes, 0)
}

type PayloadBudgetStatus struct {
	Enabled        bool  `json:"enabled"`
	LimitBytes     int64 `json:"limit_bytes"`
	UsedBytes      int64 `json:"used_bytes"`
	RemainingBytes int64 `json:"remaining_bytes"`
	AtCapacity     bool  `json:"at_capacity"`
}

func (s *Store) payloadBudgetStatus(ctx context.Context) (PayloadBudgetStatus, error) {
	out := PayloadBudgetStatus{Enabled: s.maxResidentPayloadBytes > 0, LimitBytes: s.maxResidentPayloadBytes}
	if err := s.db.QueryRowContext(ctx, "SELECT used_bytes FROM payload_budget WHERE singleton=1").Scan(&out.UsedBytes); err != nil {
		return out, err
	}
	if out.Enabled {
		out.AtCapacity = out.UsedBytes >= out.LimitBytes
		if !out.AtCapacity {
			out.RemainingBytes = out.LimitBytes - out.UsedBytes
		}
	}
	return out, nil
}
