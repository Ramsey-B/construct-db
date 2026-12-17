package ingest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

// ErrLeaseExpired means the worker no longer owns the run. Its checkpoint is
// not stored.
var ErrLeaseExpired = errors.New("ingest lease expired")

type leaseContextKey struct{}

// WithLease marks a run whose checkpoints must be made by the worker that
// claimed it.
func WithLease(ctx context.Context, leaseID string) context.Context {
	return context.WithValue(ctx, leaseContextKey{}, leaseID)
}

// Queue is the durable list of connection runs. A connection has one active
// lease. The next run is due only after the previous one finishes and its
// wait has elapsed. Claims rotate across tenants and stay inside the memory budget.
type Queue struct {
	db        *sql.DB
	namespace string
	budget    int64
}

const defaultBudget = 2 << 30

// Reservation is the sandbox hard limit for a memory class.
func Reservation(class string) (int64, error) {
	switch class {
	case "", "small":
		return 64 << 20, nil
	case "standard":
		return 512 << 20, nil
	case "large":
		return 1 << 30, nil
	default:
		return 0, errors.New("invalid memory class")
	}
}

// SetBudget is the total reservation this worker may hold.
func (q *Queue) SetBudget(bytes int64) error {
	if q == nil || bytes <= 0 {
		return errors.New("invalid ingest queue")
	}
	q.budget = bytes
	return nil
}

func (q *Queue) limit() int64 {
	if q == nil || q.budget <= 0 {
		return defaultBudget
	}
	return q.budget
}

// Claim is one leased run.
type Claim struct {
	Tenant       string
	ConnectionID string
	LeaseID      string
}

// Job is a connection to run repeatedly. The lease is how long a silent
// worker may hold it; each saved page extends it. Class is small, standard,
// or large.
type Job struct {
	Tenant       string
	ConnectionID string
	Wait         time.Duration
	Lease        time.Duration
	Class        string
}

// NewQueue binds the queue for one namespace.
func NewQueue(db *sql.DB, namespace string) (*Queue, error) {
	if db == nil || !progressNamespace.MatchString(namespace) {
		return nil, errors.New("invalid ingest queue")
	}
	return &Queue{db: db, namespace: namespace}, nil
}

// Init creates the queue table.
func (q *Queue) Init(ctx context.Context) error {
	return EnsureSchema(ctx, q.db)
}

// Put adds a connection. The first run is due immediately. A later put does
// not interrupt a lease.
func (q *Queue) Put(ctx context.Context, job Job) error {
	reserved, err := Reservation(job.Class)
	if q == nil || err != nil || !progressID(job.Tenant) || !progressID(job.ConnectionID) || !positive(job.Wait) || !positive(job.Lease) {
		return errors.New("invalid ingest queue")
	}
	class := job.Class
	if class == "" {
		class = "small"
	}
	_, err = q.db.ExecContext(ctx, `INSERT INTO lake_ingest.queue
(namespace, tenant, connection_id, wait_ms, lease_ms, next_due, memory_class, reserved_bytes)
VALUES ($1,$2,$3,$4,$5, transaction_timestamp(), $6, $7)
ON CONFLICT (namespace, tenant, connection_id) DO UPDATE SET
wait_ms=EXCLUDED.wait_ms, lease_ms=EXCLUDED.lease_ms, memory_class=EXCLUDED.memory_class,
reserved_bytes=EXCLUDED.reserved_bytes`,
		q.namespace, job.Tenant, job.ConnectionID, job.Wait.Milliseconds(), job.Lease.Milliseconds(), class, reserved)
	return err
}

// Claim takes the due connection with the highest tenant deficit that still
// fits the memory budget. A tenant that just ran yields to one that has not.
func (q *Queue) Claim(ctx context.Context) (Claim, bool, error) {
	if q == nil {
		return Claim{}, false, errors.New("invalid ingest queue")
	}
	id, err := newLeaseID()
	if err != nil {
		return Claim{}, false, err
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return Claim{}, false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.fairness (namespace, tenant, deficit)
SELECT namespace, tenant, 0 FROM lake_ingest.queue WHERE namespace=$1
ON CONFLICT DO NOTHING`, q.namespace); err != nil {
		return Claim{}, false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_ingest.fairness f SET deficit=deficit+1
WHERE namespace=$1 AND EXISTS (
 SELECT 1 FROM lake_ingest.queue q
 WHERE q.namespace=f.namespace AND q.tenant=f.tenant
 AND q.next_due <= transaction_timestamp()
 AND (q.lease_expires IS NULL OR q.lease_expires <= transaction_timestamp())
 AND q.reserved_bytes + COALESCE((SELECT SUM(reserved_bytes) FROM lake_ingest.queue a
  WHERE a.namespace=q.namespace AND a.lease_expires > transaction_timestamp()), 0) <= $2
 AND NOT EXISTS (
  SELECT 1 FROM lake_ingest.connections c
  JOIN lake_ingest.pauses p ON p.namespace=c.namespace AND p.scope=c.host_scope
  WHERE c.namespace=q.namespace AND c.tenant=q.tenant AND c.connection_id=q.connection_id
  AND c.host_scope <> '' AND p.not_before > transaction_timestamp()))`, q.namespace, q.limit()); err != nil {
		return Claim{}, false, err
	}
	var claim Claim
	err = tx.QueryRowContext(ctx, `WITH choice AS (
SELECT q.tenant, q.connection_id
FROM lake_ingest.queue q
JOIN lake_ingest.fairness f ON f.namespace=q.namespace AND f.tenant=q.tenant
WHERE q.namespace=$1 AND q.next_due <= transaction_timestamp()
AND (q.lease_expires IS NULL OR q.lease_expires <= transaction_timestamp())
AND q.reserved_bytes + COALESCE((SELECT SUM(reserved_bytes) FROM lake_ingest.queue a
 WHERE a.namespace=q.namespace AND a.lease_expires > transaction_timestamp()), 0) <= $3
AND NOT EXISTS (
 SELECT 1 FROM lake_ingest.connections c
 JOIN lake_ingest.pauses p ON p.namespace=c.namespace AND p.scope=c.host_scope
 WHERE c.namespace=q.namespace AND c.tenant=q.tenant AND c.connection_id=q.connection_id
 AND c.host_scope <> '' AND p.not_before > transaction_timestamp())
ORDER BY f.deficit DESC, q.next_due, q.tenant, q.connection_id
FOR UPDATE OF q SKIP LOCKED
LIMIT 1)
UPDATE lake_ingest.queue q
SET lease_id=$2, lease_expires=transaction_timestamp() + (q.lease_ms * interval '1 millisecond')
FROM choice
WHERE q.namespace=$1 AND q.tenant=choice.tenant AND q.connection_id=choice.connection_id
RETURNING q.tenant, q.connection_id, q.lease_id`, q.namespace, id, q.limit()).Scan(&claim.Tenant, &claim.ConnectionID, &claim.LeaseID)
	if errors.Is(err, sql.ErrNoRows) {
		return Claim{}, false, nil
	}
	if err != nil {
		return Claim{}, false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_ingest.fairness SET deficit=deficit-1 WHERE namespace=$1 AND tenant=$2`, q.namespace, claim.Tenant); err != nil {
		return Claim{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return Claim{}, false, err
	}
	return claim, true, nil
}

// Finish releases a live lease and schedules the next run after the wait.
func (q *Queue) Finish(ctx context.Context, leaseID string) error {
	if q == nil || !progressID(leaseID) {
		return errors.New("invalid ingest queue")
	}
	result, err := q.db.ExecContext(ctx, `UPDATE lake_ingest.queue
SET lease_id=NULL, lease_expires=NULL, finished_at=transaction_timestamp(),
next_due=transaction_timestamp() + (wait_ms * interval '1 millisecond')
WHERE namespace=$1 AND lease_id=$2 AND lease_expires > transaction_timestamp()`, q.namespace, leaseID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseExpired
	}
	return nil
}

func fence(ctx context.Context, tx *sql.Tx, namespace string) error {
	id, ok := ctx.Value(leaseContextKey{}).(string)
	if !ok || id == "" {
		return nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_ingest.queue
SET lease_expires=transaction_timestamp() + (lease_ms * interval '1 millisecond')
WHERE namespace=$1 AND lease_id=$2 AND lease_expires > transaction_timestamp()`, namespace, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseExpired
	}
	return nil
}

func positive(d time.Duration) bool {
	return d >= time.Millisecond && d <= 7*24*time.Hour
}

func newLeaseID() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
