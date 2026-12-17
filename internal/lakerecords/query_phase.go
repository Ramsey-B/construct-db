package lakerecords

import (
	"context"
	"time"
)

// QueryPhaseEvent describes adapter work, not SQL or user data. Index identifies
// a source check/staging statement in this compiled query; otherwise it is -1. End is
// emitted on failure too. Observers run synchronously and must remain lightweight.
type QueryPhaseEvent struct {
	Phase   string
	Index   int
	End     bool
	Elapsed time.Duration
}

type queryPhaseObserverKey struct{}

func WithQueryPhaseObserver(ctx context.Context, observe func(QueryPhaseEvent)) context.Context {
	return context.WithValue(ctx, queryPhaseObserverKey{}, observe)
}

func queryPhase(ctx context.Context, phase string, index int) func() {
	fn, ok := ctx.Value(queryPhaseObserverKey{}).(func(QueryPhaseEvent))
	if !ok || fn == nil {
		return func() {}
	}
	fn(QueryPhaseEvent{Phase: phase, Index: index})
	start := time.Now()
	return func() { fn(QueryPhaseEvent{Phase: phase, Index: index, End: true, Elapsed: time.Since(start)}) }
}
