package authority

import (
	"context"
	"database/sql"
	"time"
)

// MaintenanceRecovery is an explicitly installed, single-row completion journal.
// It can recover known-finished native work, never infer termination from time,
// a disconnected owner, a PID, or a caller-supplied boolean.
type MaintenanceRecovery struct{ s *Store }

type MaintenanceRecoveryStatus struct {
	Phase                    string
	Epoch, Recoveries        int64
	CompletedAt, RecoveredAt *time.Time
}

// InitializeMaintenanceRecovery is additive and offline. It never overwrites an
// existing journal, adopts an existing gate, or upgrades/reset authoritative data.
func InitializeMaintenanceRecovery(ctx context.Context, s *Store) error {
	if s == nil {
		return ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	var version int
	var binding, token string
	if err = tx.QueryRowContext(ctx, "SELECT version,binding,maintenance_token FROM "+s.ns+".control WHERE id=1 FOR UPDATE").Scan(&version, &binding, &token); err != nil {
		return err
	}
	if version != 3 || binding != s.Binding {
		return ErrInvariant
	}
	if token != "" {
		return ErrMaintenanceBlocked
	}
	_, err = tx.ExecContext(ctx, `CREATE TABLE `+s.ns+`.maintenance_completion (
id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL CHECK(version=1),binding TEXT NOT NULL,
token TEXT NOT NULL DEFAULT '',epoch BIGINT NOT NULL DEFAULT 0,
phase TEXT NOT NULL DEFAULT 'idle' CHECK(phase IN ('idle','executing','completed','released','recovered')),
completed_at TIMESTAMPTZ,recovered_at TIMESTAMPTZ,recoveries BIGINT NOT NULL DEFAULT 0 CHECK(recoveries>=0))`)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".maintenance_completion(id,version,binding) VALUES(1,1,$1)", s.Binding); err != nil {
		return err
	}
	return tx.Commit()
}

func OpenMaintenanceRecovery(ctx context.Context, s *Store) (*MaintenanceRecovery, error) {
	if s == nil {
		return nil, ErrInvalid
	}
	r := &MaintenanceRecovery{s: s}
	if _, err := r.Status(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *MaintenanceRecovery) Status(ctx context.Context) (MaintenanceRecoveryStatus, error) {
	var out MaintenanceRecoveryStatus
	var version int
	var binding string
	err := r.s.db.QueryRowContext(ctx, "SELECT version,binding,phase,epoch,recoveries,completed_at,recovered_at FROM "+r.s.ns+".maintenance_completion WHERE id=1").Scan(&version, &binding, &out.Phase, &out.Epoch, &out.Recoveries, &out.CompletedAt, &out.RecoveredAt)
	if err != nil {
		return out, err
	}
	if version != 1 || binding != r.s.Binding {
		return out, ErrInvariant
	}
	return out, nil
}

func changedOne(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrInvariant
	}
	return nil
}

func (r *MaintenanceRecovery) begin(ctx context.Context, tx *sql.Tx, token string, epoch int64) error {
	return changedOne(tx.ExecContext(ctx, `UPDATE `+r.s.ns+`.maintenance_completion SET token=$1,epoch=$2,phase='executing',completed_at=NULL
WHERE id=1 AND version=1 AND binding=$3 AND phase IN ('idle','released','recovered')`, token, epoch, r.s.Binding))
}

// completed is called ONLY after a confirmed native commit or confirmed rollback.
// It has a separate durable commit from release, so a successor can distinguish
// finished work whose owner crashed during the handoff from unknown native work.
func (r *MaintenanceRecovery) completed(ctx context.Context, token string, epoch int64) error {
	tx, err := r.s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	var got string
	var current int64
	if err = tx.QueryRowContext(ctx, "SELECT maintenance_token,epoch FROM "+r.s.ns+".control WHERE id=1 FOR UPDATE").Scan(&got, &current); err != nil {
		return err
	}
	if got != token || current != epoch || token == "" {
		return ErrFenced
	}
	if err = changedOne(tx.ExecContext(ctx, `UPDATE `+r.s.ns+`.maintenance_completion SET phase='completed',completed_at=clock_timestamp()
WHERE id=1 AND version=1 AND binding=$3 AND token=$1 AND epoch=$2 AND phase='executing'`, token, epoch, r.s.Binding)); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *MaintenanceRecovery) released(ctx context.Context, tx *sql.Tx, token string, epoch int64) error {
	return changedOne(tx.ExecContext(ctx, `UPDATE `+r.s.ns+`.maintenance_completion SET phase='released'
WHERE id=1 AND version=1 AND binding=$3 AND token=$1 AND epoch=$2 AND phase='completed' AND completed_at IS NOT NULL`, token, epoch, r.s.Binding))
}

// RecoverCompleted atomically clears only a matching completed gate and advances
// the authority epoch. The old owner cannot then acknowledge or release a newer
// operation. Normal native epoch activation is still required before publication.
// Unknown recovery commits are safe to re-read: a missing gate is a no-op.
func (r *MaintenanceRecovery) RecoverCompleted(ctx context.Context) (bool, error) {
	tx, err := r.s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return false, err
	}
	var token, binding string
	var epoch int64
	var version int
	if err = tx.QueryRowContext(ctx, "SELECT version,binding,maintenance_token,epoch FROM "+r.s.ns+".control WHERE id=1 FOR UPDATE").Scan(&version, &binding, &token, &epoch); err != nil {
		return false, err
	}
	if version != 3 || binding != r.s.Binding {
		return false, ErrInvariant
	}
	if token == "" {
		return false, nil
	}
	var recorded, phase, recordBinding string
	var recordEpoch int64
	var recordVersion int
	var completed *time.Time
	if err = tx.QueryRowContext(ctx, "SELECT version,binding,token,epoch,phase,completed_at FROM "+r.s.ns+".maintenance_completion WHERE id=1 FOR UPDATE").Scan(&recordVersion, &recordBinding, &recorded, &recordEpoch, &phase, &completed); err != nil {
		return false, err
	}
	if recordVersion != 1 || recordBinding != binding || recorded != token || recordEpoch != epoch {
		return false, ErrInvariant
	}
	if phase != "completed" || completed == nil {
		return false, ErrMaintenanceBlocked
	}
	if err = changedOne(tx.ExecContext(ctx, "UPDATE "+r.s.ns+".control SET maintenance_token='',epoch=epoch+1 WHERE id=1 AND maintenance_token=$1 AND epoch=$2", token, epoch)); err != nil {
		return false, err
	}
	if err = changedOne(tx.ExecContext(ctx, "UPDATE "+r.s.ns+".maintenance_completion SET phase='recovered',recovered_at=clock_timestamp(),recoveries=recoveries+1 WHERE id=1 AND token=$1 AND epoch=$2", token, epoch)); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
