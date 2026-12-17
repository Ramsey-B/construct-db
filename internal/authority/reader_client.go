package authority

import (
	"context"
	"path/filepath"
)

// ReaderClient holds only guard + trusted process configuration, never a lake
// handle. Every supported query goes through RunQuery. No in-process fallback.
// Slots bound preflight/response allocations locally; the durable guard enforces
// the shared cross-coordinator limit. Admission is fail-fast, not an unbounded queue.
type ReaderClient struct {
	guard   *ReaderGuard
	process ReaderProcess
	slots   chan struct{}
}

func NewReaderClient(g *ReaderGuard, process ReaderProcess, slots int) (*ReaderClient, error) {
	if g == nil || !filepath.IsAbs(process.Path) || slots < 1 || slots > 64 || process.Env == nil {
		return nil, ErrInvalid
	}
	process.Args = append([]string{}, process.Args...)
	process.Env = append([]string{}, process.Env...)
	process.Stdin, process.Stdout, process.Stderr = nil, nil, nil
	return &ReaderClient{guard: g, process: process, slots: make(chan struct{}, slots)}, nil
}

func (c *ReaderClient) Query(ctx context.Context, tenant string, q ReaderQuery) (ReaderQueryResult, error) {
	if err := ctx.Err(); err != nil {
		return ReaderQueryResult{}, err
	}
	select {
	case c.slots <- struct{}{}:
	default:
		return ReaderQueryResult{}, ErrCapacity
	}
	defer func() { <-c.slots }()
	return c.guard.RunQuery(ctx, tenant, c.process, q)
}
