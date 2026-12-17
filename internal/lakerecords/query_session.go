package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Reuse is private to one reader, never a publisher or a global SQL pool. The
// gate covers the complete validated operation, including coverage probes.
type querySession struct {
	gate            chan struct{}
	db              *sql.DB
	tenant          string
	closed          bool
	projectionHints projectionHints // Only accessed while gate is held.
}

type QueryEngineEvent struct {
	Phase   string
	Elapsed time.Duration
}
type queryEngineObserverKey struct{}

// WithQueryEngineObserver measures actual initialization/teardown, not scan time.
func WithQueryEngineObserver(ctx context.Context, observe func(QueryEngineEvent)) context.Context {
	return context.WithValue(ctx, queryEngineObserverKey{}, observe)
}

func queryEngineEvent(ctx context.Context, phase string, start time.Time) {
	if fn, ok := ctx.Value(queryEngineObserverKey{}).(func(QueryEngineEvent)); ok && fn != nil {
		fn(QueryEngineEvent{Phase: phase, Elapsed: time.Since(start)})
	}
}

func (r *QueryReader) queryDB(ctx context.Context, tenant string) (*sql.DB, func(bool), error) {
	return r.queryDBFor(ctx, tenant, "execution")
}

// Index admission and execution share the existing bounded reader, not separate
// engines/caches per hop. Each checkout is exclusive and tenant-scoped; immutable
// snapshot selection and field-coverage authorization still happen on every use.
func (r *QueryReader) queryDBFor(ctx context.Context, tenant, purpose string) (*sql.DB, func(bool), error) {
	open := func() (*sql.DB, error) {
		start := time.Now()
		db, err := r.open(ctx)
		queryEngineEvent(ctx, "open", start)
		return db, err
	}
	closeDB := func(db *sql.DB) {
		start := time.Now()
		db.Close()
		queryEngineEvent(ctx, "close", start)
	}
	s := r.session
	if s == nil {
		db, err := open()
		if err != nil {
			return nil, nil, err
		}
		finish := observeQueryDB(ctx, db, purpose)
		return db, func(bool) { finish(); closeDB(db) }, nil
	}
	endQueue := queryPhase(ctx, "engine_queue", -1)
	select {
	case s.gate <- struct{}{}:
	case <-ctx.Done():
		endQueue()
		return nil, nil, ctx.Err()
	}
	endQueue()
	unlock := func() { <-s.gate }
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, nil, err
	}
	if s.closed {
		unlock()
		return nil, nil, errors.New("query reader closed")
	}
	if s.db != nil && s.tenant != tenant {
		closeDB(s.db)
		s.db = nil
	}
	if s.db == nil {
		db, err := open()
		if err != nil {
			unlock()
			return nil, nil, err
		}
		s.db, s.tenant = db, tenant
	}
	finish := observeQueryDB(ctx, s.db, purpose)
	return s.db, func(success bool) {
		finish()
		if !success || ctx.Err() != nil {
			closeDB(s.db)
			s.db = nil
		}
		unlock()
	}, nil
}

// Close first rejects new Capture/Execute calls, drains all active operations
// (including non-reused engines), then retires this reader's execution owner.
// Retrying Close reconciles a failed/unknown retirement. No timeout proves exit.
func (r *QueryReader) Close() error {
	r.lifetime.closeMu.Lock()
	defer r.lifetime.closeMu.Unlock()
	r.lifetime.mu.Lock()
	r.lifetime.closed = true
	r.lifetime.mu.Unlock()
	r.lifetime.active.Wait()
	if err := r.closeQueryEngine(); err != nil {
		return err
	}
	if r.owner != nil && !r.owner.external && !r.owner.retired {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.admission.retireQueryOwner(ctx, r.owner.id); err != nil {
			return err
		}
		r.owner.retired = true
	}
	return nil
}

func (r *QueryReader) closeQueryEngine() error {
	if r.session == nil {
		return nil
	}
	s := r.session
	s.gate <- struct{}{}
	defer func() { <-s.gate }()
	s.closed = true
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}
