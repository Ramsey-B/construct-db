package lakerecords

import (
	"context"
	"time"
)

// FieldValueNominationPhaseEvent reports value-free work for one nomination
// phase. It deliberately excludes tenant, collection, field, value, digest,
// record and object-key identity. The observer is diagnostic telemetry only;
// it cannot change evidence, relationship authority or retry behavior.
type FieldValueNominationPhaseEvent struct {
	Phase               string
	Success             bool
	Elapsed             time.Duration
	References          int
	ProbeValues         int
	CoverageCollections int
	PostingCuts         int
	Candidates          int
}

type fieldValueNominationPhaseObserverKey struct{}

// WithFieldValueNominationPhaseObserver adds an optional process-local
// nomination observer to ctx.
func WithFieldValueNominationPhaseObserver(ctx context.Context, observe func(FieldValueNominationPhaseEvent)) context.Context {
	return context.WithValue(ctx, fieldValueNominationPhaseObserverKey{}, observe)
}

func observeFieldValueNominationPhase(ctx context.Context, event FieldValueNominationPhaseEvent) {
	observe, ok := ctx.Value(fieldValueNominationPhaseObserverKey{}).(func(FieldValueNominationPhaseEvent))
	if !ok || observe == nil {
		return
	}
	observe(event)
}
