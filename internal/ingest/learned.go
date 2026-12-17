package ingest

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"time"
)

const (
	learnedStart  = 8
	learnedStride = 4
	learnedMax    = 1000
	learnedWindow = time.Minute
)

// Learner is the rate used when a connection does not set one. It starts
// small, rises after clean responses, and drops by half on a 429 or 503.
type Learner interface {
	Limit(ctx context.Context, scope string) (int64, time.Duration, error)
	Observe(ctx context.Context, scope string, status int) error
}

// Learned is the durable rate for one namespace and host.
type Learned struct {
	db        *sql.DB
	namespace string
}

// NewLearned binds learned rates for one namespace.
func NewLearned(db *sql.DB, namespace string) (*Learned, error) {
	if db == nil || !progressNamespace.MatchString(namespace) {
		return nil, errors.New("invalid learned limit")
	}
	return &Learned{db: db, namespace: namespace}, nil
}

// Limit returns the current rate, creating the conservative start on first use.
func (l *Learned) Limit(ctx context.Context, scope string) (int64, time.Duration, error) {
	if l == nil || !validScope(scope) {
		return 0, 0, errors.New("invalid learned limit")
	}
	if _, err := l.db.ExecContext(ctx, `INSERT INTO lake_ingest.learned
(namespace, scope, rate_limit, rate_window_ms, successes, cuts, last_status)
VALUES ($1,$2,$3,$4,0,0,0) ON CONFLICT DO NOTHING`, l.namespace, scope, learnedStart, learnedWindow.Milliseconds()); err != nil {
		return 0, 0, err
	}
	var limit, windowMS int64
	err := l.db.QueryRowContext(ctx, `SELECT rate_limit, rate_window_ms FROM lake_ingest.learned
WHERE namespace=$1 AND scope=$2`, l.namespace, scope).Scan(&limit, &windowMS)
	if err != nil {
		return 0, 0, err
	}
	return limit, time.Duration(windowMS) * time.Millisecond, nil
}

// Observe records one response. A configured connection rate does not call this.
func (l *Learned) Observe(ctx context.Context, scope string, status int) error {
	if l == nil || !validScope(scope) {
		return errors.New("invalid learned limit")
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.learned
(namespace, scope, rate_limit, rate_window_ms, successes, cuts, last_status)
VALUES ($1,$2,$3,$4,0,0,0) ON CONFLICT DO NOTHING`, l.namespace, scope, learnedStart, learnedWindow.Milliseconds()); err != nil {
		return err
	}
	var limit, successes, cuts int64
	if err = tx.QueryRowContext(ctx, `SELECT rate_limit, successes, cuts FROM lake_ingest.learned
WHERE namespace=$1 AND scope=$2 FOR UPDATE`, l.namespace, scope).Scan(&limit, &successes, &cuts); err != nil {
		return err
	}
	next, streak, cut := learn(limit, successes, status)
	if cut {
		cuts++
	}
	if next == limit && streak == successes && !cut {
		return nil
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_ingest.learned
SET rate_limit=$3, successes=$4, cuts=$5, last_status=$6
WHERE namespace=$1 AND scope=$2`, l.namespace, scope, next, streak, cuts, status); err != nil {
		return err
	}
	return tx.Commit()
}

func learn(limit, successes int64, status int) (int64, int64, bool) {
	if limit < 1 {
		limit = learnedStart
	}
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		next := limit / 2
		if next < 1 {
			next = 1
		}
		return next, 0, true
	}
	if status < 200 || status >= 300 {
		return limit, successes, false
	}
	successes++
	if successes < learnedStride {
		return limit, successes, false
	}
	next := limit + limit/2
	if next <= limit {
		next = limit + 1
	}
	if next > learnedMax {
		next = learnedMax
	}
	return next, 0, false
}

func (p *Proxy) observe(ctx context.Context, scope string, status int) error {
	if p == nil || p.learner == nil || p.rateLimit > 0 {
		return nil
	}
	return p.learner.Observe(ctx, scope, status)
}
