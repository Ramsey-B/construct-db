package backgroundwork

import (
	"context"
	"time"
)

// BatchQueue is optional. A batch contains 1..MaxEnqueueBatch jobs for one tenant.
// It preserves input order and the single-enqueue
// identity, supersession and priority semantics, committing all entries together.
// A failed/unknown commit may be retried using the same identities. It does not
// combine job leases, executions, budgets or completion authority.
type BatchQueue interface {
	EnqueueBatch(context.Context, []EnqueueRequest) ([]EnqueueResult, error)
}

const MaxEnqueueBatch = 32

type EnqueueRequest struct {
	Spec      JobSpec
	Priority  int
	NotBefore time.Time
}
