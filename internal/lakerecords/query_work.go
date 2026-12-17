package lakerecords

import (
	"context"
	"database/sql"
)

type queryDBObserverKey struct{}
type queryStatementObserverKey struct{}

// WithQueryDBObserver installs optional in-process qualification instrumentation.
// The callback runs with exclusive access to the connection; its returned cleanup
// runs before release/close, including on failure. Reused connections are observed
// on every checkout, not only initialization. Background connections do not inherit
// a request's observer. Observers must not change data, admission or query settings.
// No instrumentation SQL, logging, or extra connections run when this is absent.
func WithQueryDBObserver(ctx context.Context, observe func(*sql.DB, string) func()) context.Context {
	return context.WithValue(ctx, queryDBObserverKey{}, observe)
}

func observeQueryDB(ctx context.Context, db *sql.DB, purpose string) func() {
	if fn, ok := ctx.Value(queryDBObserverKey{}).(func(*sql.DB, string) func()); ok && fn != nil {
		if finish := fn(db, purpose); finish != nil {
			return finish
		}
	}
	return func() {}
}

// WithQueryStatementObserver reports every foreground Trino statement, including
// guards, payloads and failed attempts. It exposes no SQL or row values. Consumers
// may retrieve engine profiles separately; missing profiles are not zero work.
func WithQueryStatementObserver(ctx context.Context, observe func(string, error)) context.Context {
	return context.WithValue(ctx, queryStatementObserverKey{}, observe)
}

func observeQueryStatement(ctx context.Context, id string, err error) {
	if fn, ok := ctx.Value(queryStatementObserverKey{}).(func(string, error)); ok && fn != nil {
		fn(id, err)
	}
}
