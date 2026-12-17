package authority

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

var ErrReaderAdmissionClosed = errors.New("reader admission is draining")

// ReaderGuard protects a whole ownership domain, not a per-tenant snapshot.
// Registrations never expire out of protection: only confirmed process exit can
// release them. This conservative gate is NOT permission to run physical GC.
type ReaderGuard struct {
	s   *Store
	cfg ReaderGuardConfig
}
type ReaderGuardConfig struct{ Lifetime, PollInterval, MetadataTimeout time.Duration }

func DefaultReaderGuardConfig() ReaderGuardConfig {
	return ReaderGuardConfig{30 * time.Second, 100 * time.Millisecond, time.Second}
}

type ReaderDrain struct{ token string }
type ReaderDrainStatus struct {
	Registered, Overdue int
	Quiescent           bool
}

// InitializeReaderGuard is explicit and additive. Capacity is persisted so
// different supervisors cannot silently choose different admission limits.
func InitializeReaderGuard(ctx context.Context, s *Store, maxReaders int) error {
	if s == nil || maxReaders < 1 || maxReaders > 64 {
		return ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TABLE `+s.ns+`.reader_gate (
id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL,binding TEXT NOT NULL,
max_readers INTEGER NOT NULL CHECK(max_readers BETWEEN 1 AND 64),drain_token TEXT NOT NULL DEFAULT '');
CREATE TABLE `+s.ns+`.reader_registrations (
token TEXT PRIMARY KEY,tenant TEXT NOT NULL,registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
deadline TIMESTAMPTZ NOT NULL);`)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".reader_gate(id,version,binding,max_readers) VALUES(1,1,$1,$2)", s.Binding, maxReaders); err != nil {
		return err
	}
	return tx.Commit()
}

func OpenReaderGuard(ctx context.Context, s *Store, c ReaderGuardConfig) (*ReaderGuard, error) {
	if s == nil || c.Lifetime < time.Millisecond || c.Lifetime > time.Minute || c.PollInterval < time.Millisecond || c.PollInterval > time.Second || c.MetadataTimeout < time.Millisecond || c.MetadataTimeout > time.Second {
		return nil, ErrInvalid
	}
	g := &ReaderGuard{s, c}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, _, err = g.lock(ctx, tx); err != nil {
		return nil, err
	}
	return g, nil
}

func guardToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func (g *ReaderGuard) lock(ctx context.Context, tx *sql.Tx) (string, int, error) {
	var version, cap int
	var binding, drain string
	err := tx.QueryRowContext(ctx, "SELECT version,binding,max_readers,drain_token FROM "+g.s.ns+".reader_gate WHERE id=1 FOR UPDATE").Scan(&version, &binding, &cap, &drain)
	if err != nil {
		return "", 0, err
	}
	if version != 1 || binding != g.s.Binding || cap < 1 || cap > 64 {
		return "", 0, ErrInvariant
	}
	return drain, cap, nil
}

// reserve commits before a child can start, closing the launch-versus-drain race.
// Unknown commit outcomes leave a conservative orphan, never an unprotected child.
func (g *ReaderGuard) reserve(ctx context.Context, tenant string) (string, error) {
	if !validID(tenant) {
		return "", ErrInvalid
	}
	token, err := guardToken()
	if err != nil {
		return "", err
	}
	work, cancel := context.WithTimeout(ctx, g.cfg.MetadataTimeout)
	defer cancel()
	tx, err := g.s.db.BeginTx(work, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	drain, capacity, err := g.lock(work, tx)
	if err != nil {
		return "", err
	}
	if drain != "" {
		return "", ErrReaderAdmissionClosed
	}
	var count int
	if err = tx.QueryRowContext(work, "SELECT count(*) FROM "+g.s.ns+".reader_registrations").Scan(&count); err != nil {
		return "", err
	}
	if count >= capacity {
		return "", ErrCapacity
	}
	if _, err = tx.ExecContext(work, "INSERT INTO "+g.s.ns+".reader_registrations(token,tenant,deadline) VALUES($1,$2,clock_timestamp()+$3*interval '1 microsecond')", token, tenant, g.cfg.Lifetime.Microseconds()); err != nil {
		return "", err
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	return token, nil
}

func (g *ReaderGuard) alive(ctx context.Context, token string) error {
	work, cancel := context.WithTimeout(ctx, g.cfg.MetadataTimeout)
	defer cancel()
	var active bool
	err := g.s.db.QueryRowContext(work, "SELECT deadline>clock_timestamp() FROM "+g.s.ns+".reader_registrations WHERE token=$1", token).Scan(&active)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvariant
	}
	if err != nil {
		return err
	}
	if !active {
		return context.DeadlineExceeded
	}
	return nil
}

// Only RunProcess calls release, after no process started or Wait confirmed exit.
// An unconfirmed release may retain protection. Never retry admission to repair
// that row; even an unknown successful deletion follows confirmed process exit.
func (g *ReaderGuard) release(token string) error {
	ctx, cancel := context.WithTimeout(context.Background(), g.cfg.MetadataTimeout)
	defer cancel()
	r, err := g.s.db.ExecContext(ctx, "DELETE FROM "+g.s.ns+".reader_registrations WHERE token=$1", token)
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
	return nil
}

// BeginDrain durably rejects new admissions, including after coordinator restart.
// An existing drain cannot be stolen on a timer. Keep the returned token private.
func (g *ReaderGuard) BeginDrain(ctx context.Context) (ReaderDrain, error) {
	token, err := guardToken()
	if err != nil {
		return ReaderDrain{}, err
	}
	tx, err := g.s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReaderDrain{}, err
	}
	defer tx.Rollback()
	drain, _, err := g.lock(ctx, tx)
	if err != nil {
		return ReaderDrain{}, err
	}
	if drain != "" {
		return ReaderDrain{}, ErrReaderAdmissionClosed
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+g.s.ns+".reader_gate SET drain_token=$1 WHERE id=1", token); err != nil {
		return ReaderDrain{}, err
	}
	if err = tx.Commit(); err != nil {
		return ReaderDrain{}, err
	}
	return ReaderDrain{token}, nil
}

func (g *ReaderGuard) DrainStatus(ctx context.Context, d ReaderDrain) (ReaderDrainStatus, error) {
	tx, err := g.s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReaderDrainStatus{}, err
	}
	defer tx.Rollback()
	token, _, err := g.lock(ctx, tx)
	if err != nil {
		return ReaderDrainStatus{}, err
	}
	if d.token == "" || token != d.token {
		return ReaderDrainStatus{}, ErrFenced
	}
	var out ReaderDrainStatus
	if err = tx.QueryRowContext(ctx, "SELECT count(*),count(*) FILTER(WHERE deadline<=clock_timestamp()) FROM "+g.s.ns+".reader_registrations").Scan(&out.Registered, &out.Overdue); err != nil {
		return out, err
	}
	out.Quiescent = out.Registered == 0
	return out, nil
}

// EndDrain only reopens admission; it neither releases registrations nor cancels
// readers. The owner must finish/stop any future maintenance before calling it.
func (g *ReaderGuard) EndDrain(ctx context.Context, d ReaderDrain) error {
	if d.token == "" {
		return ErrFenced
	}
	r, err := g.s.db.ExecContext(ctx, "UPDATE "+g.s.ns+".reader_gate SET drain_token='' WHERE id=1 AND drain_token=$1", d.token)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrFenced
	}
	return nil
}
