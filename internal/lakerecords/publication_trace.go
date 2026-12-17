package lakerecords

import (
	"context"
	"time"
)

// PublicationEvent reports a bounded publication phase, without record values,
// operation tokens or SQL. Parent phases include their children; do not sum both.
type PublicationEvent struct {
	Phase   string
	Started bool
	Elapsed time.Duration
	Records int
}

type publicationObserverKey struct{}

// WithPublicationObserver enables optional timing on this context only. The
// observer runs synchronously and must be concurrency-safe and non-blocking.
// Events measure attempts (including failures), not successful acknowledgments.
func WithPublicationObserver(ctx context.Context, observe func(PublicationEvent)) context.Context {
	return context.WithValue(ctx, publicationObserverKey{}, observe)
}

func publicationPhase(ctx context.Context, phase string, records int) func() {
	observe, _ := ctx.Value(publicationObserverKey{}).(func(PublicationEvent))
	if observe == nil {
		return func() {}
	}
	start := time.Now()
	observe(PublicationEvent{Phase: phase, Started: true, Records: records})
	return func() {
		observe(PublicationEvent{Phase: phase, Elapsed: time.Since(start), Records: records})
	}
}
