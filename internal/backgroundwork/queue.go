package backgroundwork

import (
	"context"
	"time"
)

type EnqueueResult struct {
	JobID      string
	Created    bool
	Superseded int64
}

// Queue extends the fenced execution store with durable admission. Enqueue
// coalesces identical work and may supersede older active work for the same
// tenant/kind/version/target/policy identity when input revisions advance.
type Queue interface {
	Store
	Enqueue(context.Context, JobSpec, int, time.Time) (EnqueueResult, error)
	Cancel(context.Context, string, string, string) error
}
