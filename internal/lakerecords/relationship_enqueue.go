package lakerecords

import (
	"context"
	"time"

	"jsonstorage/internal/backgroundwork"
)

// A seed may nominate several jobs per field. Batch only persistence, never
// execution/authority, and flush before the seed checkpoints or completes.
// Failed partial seed work replays the same idempotent candidate/job identities.
type relationshipEnqueuer struct {
	queue   backgroundwork.Queue
	pending []backgroundwork.EnqueueRequest
}

const relationshipEnqueueBatch = backgroundwork.MaxEnqueueBatch

func (b *relationshipEnqueuer) add(ctx context.Context, spec backgroundwork.JobSpec, priority int) error {
	if _, ok := b.queue.(backgroundwork.BatchQueue); !ok {
		defer queryPhase(ctx, "nomination_enqueue_single", -1)()
		_, err := b.queue.Enqueue(ctx, spec, priority, time.Now())
		return err
	}
	b.pending = append(b.pending, backgroundwork.EnqueueRequest{Spec: spec, Priority: priority, NotBefore: time.Now()})
	if len(b.pending) == relationshipEnqueueBatch {
		return b.flush(ctx)
	}
	return nil
}

func (b *relationshipEnqueuer) flush(ctx context.Context) error {
	if len(b.pending) == 0 {
		return nil
	}
	defer queryPhase(ctx, "nomination_enqueue_batch", -1)()
	if _, err := b.queue.(backgroundwork.BatchQueue).EnqueueBatch(ctx, b.pending); err != nil {
		return err
	}
	b.pending = nil
	return nil
}
