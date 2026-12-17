package authority

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync"
	"sync/atomic"
	"time"
)

func queueDDL(ns string) string {
	return `CREATE TABLE ` + ns + `.publication_queue (
tenant TEXT PRIMARY KEY REFERENCES ` + ns + `.tenants,
due_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
failures INTEGER NOT NULL DEFAULT 0 CHECK(failures BETWEEN 0 AND 32),
last_error TEXT NOT NULL DEFAULT '');
CREATE INDEX publication_queue_due ON ` + ns + `.publication_queue (due_at,tenant);`
}

// MigrateSupervision upgrades v1 domains explicitly. Stop ALL old writers and
// publishers first: an older binary does not know how to maintain this queue.
// No runtime supervisor creates/migrates authoritative state implicitly.
func MigrateSupervision(ctx context.Context, db *sql.DB, ns, binding string) error {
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
	if version == 2 || version == 3 {
		return nil
	}
	if version != 1 {
		return ErrInvariant
	}
	if _, err = tx.ExecContext(ctx, "LOCK TABLE "+ns+".tenants IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, queueDDL(ns)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+ns+".publication_queue (tenant) SELECT tenant FROM "+ns+".tenants WHERE accepted>published"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+ns+".control SET version=2 WHERE id=1"); err != nil {
		return err
	}
	return tx.Commit()
}

type PublicationTask struct {
	Tenant   string
	Sequence int64
	Failures int
	DueAt    time.Time
}

// ReadyTenants is index ordered and bounded. No full-catalog scans, per-tenant
// goroutines, growing in-memory retry map, or loading all pending payloads.
func (s *Store) ReadyTenants(ctx context.Context, limit int) ([]PublicationTask, error) {
	if limit < 1 || limit > 128 {
		return nil, ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT q.tenant,t.published+1,q.failures,q.due_at,t.accepted FROM `+s.ns+`.publication_queue q JOIN `+s.ns+`.tenants t ON t.tenant=q.tenant WHERE q.due_at<=statement_timestamp() ORDER BY q.due_at,q.tenant LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]PublicationTask, 0, limit)
	for rows.Next() {
		var task PublicationTask
		var accepted int64
		if err = rows.Scan(&task.Tenant, &task.Sequence, &task.Failures, &task.DueAt, &accepted); err != nil {
			return nil, err
		}
		if task.Sequence > accepted {
			return nil, ErrInvariant
		}
		out = append(out, task)
	}
	return out, rows.Err()
}

// DeferPublication never postpones a later sequence when an acknowledgment had
// an unknown response but actually committed. Epoch checks fence scheduling too.
func (s *Store) DeferPublication(ctx context.Context, task PublicationTask, epoch int64, delay time.Duration) error {
	if delay < time.Millisecond || delay > time.Hour {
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
	var current int64
	if err = tx.QueryRowContext(ctx, "SELECT epoch FROM "+s.ns+".control WHERE id=1 FOR SHARE").Scan(&current); err != nil {
		return err
	}
	if current != epoch {
		return ErrFenced
	}
	var published, accepted int64
	if err = tx.QueryRowContext(ctx, "SELECT published,accepted FROM "+s.ns+".tenants WHERE tenant=$1 FOR UPDATE", task.Tenant).Scan(&published, &accepted); err != nil {
		return err
	}
	if published+1 != task.Sequence || accepted == published {
		return nil
	}
	r, err := tx.ExecContext(ctx, "UPDATE "+s.ns+".publication_queue SET due_at=clock_timestamp()+$2*interval '1 microsecond',failures=least(failures+1,32),last_error='publication_retry' WHERE tenant=$1", task.Tenant, delay.Microseconds())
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
	return tx.Commit()
}

type SupervisorConfig struct {
	PageSize                                      int
	PollInterval, WorkTimeout, RetryMin, RetryMax time.Duration
	Compaction                                    *CompactionConfig // nil disables merging; copy is owned by supervisor
}

func DefaultSupervisorConfig() SupervisorConfig {
	return SupervisorConfig{PageSize: 64, PollInterval: 250 * time.Millisecond, WorkTimeout: 30 * time.Second, RetryMin: time.Second, RetryMax: time.Minute}
}
func (c SupervisorConfig) valid() bool {
	return c.PageSize >= 1 && c.PageSize <= 128 && c.PollInterval >= time.Millisecond && c.PollInterval <= time.Minute && c.WorkTimeout >= time.Millisecond && c.WorkTimeout <= time.Minute && c.RetryMin >= time.Millisecond && c.RetryMax >= c.RetryMin && c.RetryMax <= time.Hour && (c.Compaction == nil || c.Compaction.valid())
}

type SupervisorStatus struct {
	State                                                string
	LeadershipPID                                        int
	Published, RetryAttempts                             uint64
	LastProgress, LastCheck                              time.Time
	LastErrorCode                                        string // Fixed classification, never raw database/provider errors.
	CompactionChecks, Compactions, CompactionBudgetSkips uint64
	LastCompaction                                       CompactionResult
}

type Supervisor struct {
	p        *Publisher
	cfg      SupervisorConfig
	running  atomic.Bool
	guard    sync.Mutex
	status   SupervisorStatus
	learning *ProjectionLearning
}

func NewSupervisor(p *Publisher, cfg SupervisorConfig) (*Supervisor, error) {
	if p == nil || p.Store == nil || p.Lake == nil || !cfg.valid() || (p.Recovery != nil && p.Recovery.s != p.Store) {
		return nil, ErrInvalid
	}
	if cfg.Compaction != nil {
		copy := *cfg.Compaction
		cfg.Compaction = &copy
	}
	return &Supervisor{p: p, cfg: cfg, status: SupervisorStatus{State: "stopped"}}, nil
}
func (w *Supervisor) Status() SupervisorStatus {
	w.guard.Lock()
	defer w.guard.Unlock()
	return w.status
}
func (w *Supervisor) update(fn func(*SupervisorStatus)) {
	w.guard.Lock()
	defer w.guard.Unlock()
	fn(&w.status)
}

func retryDelay(min, max time.Duration, failures int) time.Duration {
	d := min
	for i := 0; i < failures && d < max; i++ {
		if d > max/2 {
			return max
		}
		d *= 2
	}
	if d > max {
		return max
	}
	return d
}

// The session lock prevents normal standby workers from churning epochs. It is
// NOT the stale-write fence; that remains the lake row updated in each commit.
// Dedicated connections are physically discarded, never returned locked to a pool.
func (s *Store) leadership(ctx context.Context) (*sql.Conn, int, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, 0, err
	}
	var acquired bool
	var pid int
	err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(hashtextextended(current_database()||':'||$1,0)),pg_backend_pid()", s.ns).Scan(&acquired, &pid)
	if err != nil {
		discardLeadership(conn)
		return nil, 0, err
	}
	if !acquired {
		// A successfully read false means no lock is held; reuse the connection.
		_ = conn.Close()
		return nil, 0, nil
	}
	return conn, pid, nil
}
func discardLeadership(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Run owns its Publisher exclusively. Start one instance per candidate owner;
// standby is automatic, but transport/setup/terminal errors return to the service
// supervisor. Never start Publisher.Run or call Acquire on this same instance.
func (w *Supervisor) Run(ctx context.Context) (result error) {
	if !w.running.CompareAndSwap(false, true) {
		return ErrInvalid
	}
	defer w.running.Store(false)
	w.update(func(s *SupervisorStatus) { *s = SupervisorStatus{State: "starting"} })
	defer func() {
		// Canceling a PostgreSQL operation can surface driver.ErrBadConn instead
		// of context.Canceled. Preserve the supervisor's shutdown contract.
		if err := ctx.Err(); err != nil {
			result = err
		}
		w.update(func(s *SupervisorStatus) {
			s.LeadershipPID = 0
			if result == nil || ctx.Err() != nil {
				s.State = "stopped"
			} else {
				s.State = "failed"
			}
		})
	}()
	var lease *sql.Conn
	for lease == nil {
		work, cancel := context.WithTimeout(ctx, w.cfg.WorkTimeout)
		conn, pid, err := w.p.Store.leadership(work)
		cancel()
		if err != nil {
			w.update(func(s *SupervisorStatus) { s.LastErrorCode = "leadership_failed" })
			return err
		}
		lease = conn
		if lease == nil {
			w.update(func(s *SupervisorStatus) { s.State = "standby" })
			if err = pause(ctx, w.cfg.PollInterval); err != nil {
				return err
			}
			continue
		}
		w.update(func(s *SupervisorStatus) { s.LeadershipPID = pid })
	}
	defer discardLeadership(lease)
	work, cancel := context.WithTimeout(ctx, w.cfg.WorkTimeout)
	if w.p.Recovery != nil {
		_, recoverErr := w.p.Recovery.RecoverCompleted(work)
		if recoverErr != nil {
			cancel()
			w.update(func(s *SupervisorStatus) { s.LastErrorCode = "maintenance_recovery_blocked" })
			return recoverErr
		}
	}
	err := w.p.Acquire(work)
	cancel()
	if err != nil {
		w.update(func(s *SupervisorStatus) { s.LastErrorCode = "activation_failed" })
		return err
	}
	nextCompaction := time.Now()
	compactionTable := 0
	for {
		work, cancel = context.WithTimeout(ctx, w.cfg.WorkTimeout)
		err = lease.PingContext(work)
		var tasks []PublicationTask
		if err == nil {
			tasks, err = w.p.Store.ReadyTenants(work, w.cfg.PageSize)
		}
		cancel()
		if err != nil {
			w.update(func(s *SupervisorStatus) { s.LastErrorCode = "discovery_or_lease_failed" })
			return err
		}
		w.update(func(s *SupervisorStatus) { s.LastCheck = time.Now(); s.State = "idle" })
		for _, task := range tasks {
			w.update(func(s *SupervisorStatus) { s.State = "publishing" })
			work, cancel = context.WithTimeout(ctx, w.cfg.WorkTimeout)
			// Check ownership before every batch, not merely once per fetched page.
			err = lease.PingContext(work)
			if err != nil {
				cancel()
				w.update(func(s *SupervisorStatus) { s.LastErrorCode = "lease_lost" })
				return err
			}
			published, publishErr := w.p.PublishWindow(work, task.Tenant)
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if publishErr != nil {
				code := publicationErrorCode(publishErr)
				if code != "publication_retry" {
					w.update(func(s *SupervisorStatus) { s.LastErrorCode = code })
					if code == "native_engine_unusable" {
						return ErrLakeUnusable
					}
					return publishErr
				}
				work, cancel = context.WithTimeout(ctx, w.cfg.WorkTimeout)
				err = w.p.Store.DeferPublication(work, task, w.p.epoch, retryDelay(w.cfg.RetryMin, w.cfg.RetryMax, task.Failures))
				cancel()
				if err != nil {
					w.update(func(s *SupervisorStatus) { s.LastErrorCode = "retry_schedule_failed" })
					return err
				}
				w.update(func(s *SupervisorStatus) { s.RetryAttempts++; s.LastErrorCode = "publication_retry" })
				continue
			}
			if published > 0 {
				w.update(func(s *SupervisorStatus) { s.Published += uint64(published); s.LastProgress = time.Now() })
			}
		}
		if w.cfg.Compaction != nil {
			work, cancel = context.WithTimeout(ctx, w.cfg.WorkTimeout)
			err = lease.PingContext(work)
			if err == nil {
				err = w.compactDue(work, &nextCompaction, &compactionTable)
			}
			cancel()
			if err != nil {
				return err
			}
		}
		if w.learning != nil {
			work, cancel = context.WithTimeout(ctx, w.cfg.WorkTimeout)
			err = lease.PingContext(work)
			if err == nil {
				_, err = w.learning.reconcile(work, w.p)
			}
			cancel()
			if err != nil {
				w.update(func(s *SupervisorStatus) { s.LastErrorCode = "projection_reconcile_failed" })
				return err
			}
		}
		if len(tasks) == 0 {
			if err = pause(ctx, w.cfg.PollInterval); err != nil {
				return err
			}
		}
	}
}
