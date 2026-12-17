package authority

import (
	"context"
	"database/sql"
)

// MigrateCompactionGate is an explicit offline v2 -> v3 migration. Stop ALL
// old writers/readers/publishers first; mixed-version operation is unsupported.
func MigrateCompactionGate(ctx context.Context, db *sql.DB, ns, binding string) error {
	if _, err := configure(db, ns, binding, DefaultLimits()); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	var version int
	var got string
	if err = tx.QueryRowContext(ctx, "SELECT version,binding FROM "+ns+".control WHERE id=1 FOR UPDATE").Scan(&version, &got); err != nil {
		return err
	}
	if got != binding {
		return ErrInvariant
	}
	if version == 3 {
		return nil
	}
	if version != 2 {
		return ErrInvariant
	}
	if _, err = tx.ExecContext(ctx, "ALTER TABLE "+ns+".control ADD COLUMN maintenance_token TEXT NOT NULL DEFAULT ''; UPDATE "+ns+".control SET version=3 WHERE id=1"); err != nil {
		return err
	}
	return tx.Commit()
}

// The durable token is committed before native maintenance starts. No lease,
// timeout, PID lookup, or successor may clear it after an uncertain outcome.
func (p *Publisher) beginMaintenance(ctx context.Context) (string, error) {
	if p.Recovery != nil && p.Recovery.s != p.Store {
		return "", ErrInvalid
	}
	token, err := guardToken()
	if err != nil {
		return "", err
	}
	tx, err := p.Store.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return "", err
	}
	var epoch int64
	var version int
	var active string
	if err = tx.QueryRowContext(ctx, "SELECT epoch,version,maintenance_token FROM "+p.Store.ns+".control WHERE id=1 FOR UPDATE").Scan(&epoch, &version, &active); err != nil {
		return "", err
	}
	if version != 3 {
		return "", ErrInvariant
	}
	if epoch != p.epoch {
		return "", ErrFenced
	}
	if active != "" {
		return "", ErrMaintenanceBlocked
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+p.Store.ns+".control SET maintenance_token=$1 WHERE id=1", token); err != nil {
		return "", err
	}
	if p.Recovery != nil {
		if err = p.Recovery.begin(ctx, tx, token, p.epoch); err != nil {
			return "", err
		}
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	return token, nil
}

func (p *Publisher) endMaintenance(ctx context.Context, token string) error {
	if p.Recovery != nil {
		if err := p.Recovery.completed(ctx, token, p.epoch); err != nil {
			return err
		}
		p.stage("compaction_after_completion")
	}
	tx, err := p.Store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, "UPDATE "+p.Store.ns+".control SET maintenance_token='' WHERE id=1 AND version=3 AND epoch=$1 AND maintenance_token=$2 AND maintenance_token<>''", p.epoch, token)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrInvariant
	}
	if p.Recovery != nil {
		if err = p.Recovery.released(ctx, tx, token, p.epoch); err != nil {
			return err
		}
	}
	return tx.Commit()
}
