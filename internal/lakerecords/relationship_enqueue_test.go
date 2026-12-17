package lakerecords

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
)

type singleTestQueue struct {
	backgroundwork.Queue
	got []backgroundwork.EnqueueRequest
}

func (q *singleTestQueue) Enqueue(_ context.Context, s backgroundwork.JobSpec, p int, n time.Time) (backgroundwork.EnqueueResult, error) {
	q.got = append(q.got, backgroundwork.EnqueueRequest{Spec: s, Priority: p, NotBefore: n})
	return backgroundwork.EnqueueResult{}, nil
}

type batchTestQueue struct {
	*singleTestQueue
	sizes []int
	fail  error
}

func (q *batchTestQueue) EnqueueBatch(_ context.Context, in []backgroundwork.EnqueueRequest) ([]backgroundwork.EnqueueResult, error) {
	q.sizes = append(q.sizes, len(in))
	if q.fail != nil {
		return nil, q.fail
	}
	q.got = append(q.got, in...)
	return make([]backgroundwork.EnqueueResult, len(in)), nil
}

func TestRelationshipEnqueueBoundedFallbackAndFailure(t *testing.T) {
	for _, batch := range []bool{false, true} {
		single := &singleTestQueue{}
		multi := &batchTestQueue{singleTestQueue: single}
		b := relationshipEnqueuer{queue: single}
		if batch {
			b.queue = multi
		}
		for i := 0; i < 67; i++ {
			if err := b.add(context.Background(), backgroundwork.JobSpec{Target: "unchanged"}, i); err != nil {
				t.Fatal(err)
			}
			if len(b.pending) >= relationshipEnqueueBatch {
				t.Fatal("unbounded pending jobs", len(b.pending))
			}
		}
		if err := b.flush(context.Background()); err != nil || len(single.got) != 67 {
			t.Fatal(single.got, err)
		}
		for i, got := range single.got {
			if got.Priority != i || got.Spec.Target != "unchanged" || got.NotBefore.IsZero() {
				t.Fatal("input order or identity changed", got)
			}
		}
		if batch && (len(multi.sizes) != 3 || multi.sizes[0] != backgroundwork.MaxEnqueueBatch || multi.sizes[1] != backgroundwork.MaxEnqueueBatch || multi.sizes[2] != 3) {
			t.Fatal("wrong flush boundaries", multi.sizes)
		}
	}
	want := errors.New("commit unavailable")
	q := &batchTestQueue{singleTestQueue: &singleTestQueue{}, fail: want}
	b := relationshipEnqueuer{queue: q}
	if err := b.add(context.Background(), backgroundwork.JobSpec{}, 1); err != nil {
		t.Fatal(err)
	}
	if err := b.flush(context.Background()); !errors.Is(err, want) || len(b.pending) != 1 || len(q.got) != 0 {
		t.Fatal("failed commit treated as completion", err)
	}
	q.fail = nil
	if err := b.flush(context.Background()); err != nil || len(b.pending) != 0 || len(q.got) != 1 {
		t.Fatal("same pending batch not retryable", err)
	}
}
