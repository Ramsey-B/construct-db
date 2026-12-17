package lakerecords

import (
	"context"
	"time"
)

// FieldValuePhaseEvent reports value-free physical work for a field-value
// worker stage or grouped publication. Parent stages can include child events;
// aggregate by phase rather than summing overlapping stage durations. It deliberately contains no tenant, collection, field,
// record, value, digest or object-key identity, so production operators can
// measure unit cost without leaking caller data into logs.
type FieldValuePhaseEvent struct {
	Phase                  string
	Success                bool
	Elapsed                time.Duration
	Units                  int
	DeclaredSourceRecords  int64
	DeclaredSourceBytes    int64
	SourceRecords          int64
	IndexedRecords         int64
	OccurrenceRows         int64
	PostingRows            int64
	OutputFiles            int
	OutputBytes            int64
	SourceReadElapsed      time.Duration
	ExtractElapsed         time.Duration
	OccurrenceWriteElapsed time.Duration
	PostingWriteElapsed    time.Duration
	FinishElapsed          time.Duration
}

type fieldValuePhaseObserverKey struct{}

// WithFieldValuePhaseObserver adds an optional, process-local observer. The
// observer is operational telemetry only and never participates in durable
// job identity, publication or retry decisions.
func WithFieldValuePhaseObserver(ctx context.Context, observe func(FieldValuePhaseEvent)) context.Context {
	return context.WithValue(ctx, fieldValuePhaseObserverKey{}, observe)
}

func observeFieldValuePhase(ctx context.Context, event FieldValuePhaseEvent) {
	observe, ok := ctx.Value(fieldValuePhaseObserverKey{}).(func(FieldValuePhaseEvent))
	if !ok || observe == nil {
		return
	}
	observe(event)
}

func timeFieldValuePhase(ctx context.Context, phase string, run func() error) (err error) {
	started := time.Now()
	defer func() {
		observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: phase, Success: err == nil, Elapsed: time.Since(started)})
	}()
	return run()
}
