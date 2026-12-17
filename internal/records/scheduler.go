package records

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Background work is optional at an individual tick. Its durable input/job is
// retried on a later tick, without treating contention as a storage failure.
var ErrBackgroundDeferred = errors.New("background work deferred for foreground requests")

const maxForegroundWaiters = 128

// Native driver cancellation has cleanup overhead. Let short summaries finish
// naturally instead of interrupting every build as soon as a request arrives.
const optimizerYieldGrace = 50 * time.Millisecond

type SchedulerStatus struct {
	Active                 string `json:"active"`
	QueuedForeground       int    `json:"queued_foreground"`
	ForegroundAdmitted     uint64 `json:"foreground_admitted"`
	ForegroundCanceled     uint64 `json:"foreground_canceled"`
	ForegroundRejected     uint64 `json:"foreground_rejected"`
	BackgroundAdmitted     uint64 `json:"background_admitted"`
	BackgroundDeferred     uint64 `json:"background_deferred"`
	OptimizerInterruptions uint64 `json:"optimizer_interruptions"`
}
type foregroundWaiter struct {
	ctx     context.Context
	ready   chan struct{}
	granted bool
}

// A single-owner admission gate, retaining the store's serialization guarantee.
// Foreground waiters are FIFO. Background calls never queue, and only derived
// index work is interruptible; archive writes/cleanup finish their bounded pass.
type storeGate struct {
	guard          sync.Mutex
	active         string
	waiters        []*foregroundWaiter
	releaseCancel  context.CancelCauseFunc
	interrupt      context.CancelCauseFunc
	interruptTimer *time.Timer
	generation     uint64
	stats          SchedulerStatus
}

// Configuration methods have no request context and are not exposed as HTTP
// mutations. Retain sync.Locker semantics for these short local operations.
func (g *storeGate) Lock() {
	if err := g.foreground(context.Background(), false); err != nil {
		panic(err)
	}
}
func (g *storeGate) Foreground(ctx context.Context) error { return g.foreground(ctx, true) }

func (g *storeGate) foreground(ctx context.Context, bounded bool) error {
	g.guard.Lock()
	if err := ctx.Err(); err != nil {
		g.stats.ForegroundCanceled++
		g.guard.Unlock()
		return err
	}
	if g.active == "" && len(g.waiters) == 0 {
		g.active = "foreground"
		g.stats.ForegroundAdmitted++
		g.guard.Unlock()
		return nil
	}
	if bounded && len(g.waiters) >= maxForegroundWaiters {
		g.stats.ForegroundRejected++
		g.guard.Unlock()
		return problem("server_busy", "foreground request queue is full; retry later")
	}
	w := &foregroundWaiter{ctx: ctx, ready: make(chan struct{})}
	g.waiters = append(g.waiters, w)
	if g.interrupt != nil && g.interruptTimer == nil {
		generation := g.generation
		g.interruptTimer = time.AfterFunc(optimizerYieldGrace, func() { g.interruptBackground(generation) })
	}
	g.guard.Unlock()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			g.guard.Lock()
			g.stats.ForegroundCanceled++
			g.guard.Unlock()
			g.Unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		g.guard.Lock()
		g.stats.ForegroundCanceled++
		granted := w.granted
		if !granted {
			for i, candidate := range g.waiters {
				if candidate == w {
					copy(g.waiters[i:], g.waiters[i+1:])
					g.waiters[len(g.waiters)-1] = nil
					g.waiters = g.waiters[:len(g.waiters)-1]
					break
				}
			}
		}
		g.guard.Unlock()
		if granted {
			g.Unlock()
		}
		return ctx.Err()
	}
}

func (g *storeGate) Background(ctx context.Context, kind string, interruptible bool) (context.Context, error) {
	g.guard.Lock()
	defer g.guard.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if g.active != "" || len(g.waiters) > 0 {
		g.stats.BackgroundDeferred++
		return nil, ErrBackgroundDeferred
	}
	workCtx, cancel := context.WithCancelCause(ctx)
	g.generation++
	g.active = kind
	g.releaseCancel = cancel
	if interruptible {
		g.interrupt = cancel
	}
	g.stats.BackgroundAdmitted++
	return workCtx, nil
}

func (g *storeGate) Unlock() {
	g.guard.Lock()
	defer g.guard.Unlock()
	if g.active == "" {
		panic("unlock of idle store gate")
	}
	if g.releaseCancel != nil {
		g.releaseCancel(nil)
	}
	if g.interruptTimer != nil {
		g.interruptTimer.Stop()
		g.interruptTimer = nil
	}
	g.releaseCancel = nil
	g.interrupt = nil
	g.active = ""
	for len(g.waiters) > 0 {
		w := g.waiters[0]
		g.waiters[0] = nil
		g.waiters = g.waiters[1:]
		if w.ctx.Err() != nil {
			continue
		}
		g.active = "foreground"
		g.stats.ForegroundAdmitted++
		w.granted = true
		close(w.ready)
		break
	}
}

func (g *storeGate) interruptBackground(generation uint64) {
	g.guard.Lock()
	defer g.guard.Unlock()
	if generation != g.generation {
		return
	}
	g.interruptTimer = nil
	if g.interrupt == nil {
		return
	}
	for _, w := range g.waiters {
		if w.ctx.Err() == nil {
			g.interrupt(ErrBackgroundDeferred)
			g.interrupt = nil
			g.stats.OptimizerInterruptions++
			return
		}
	}
}

func (g *storeGate) Status() SchedulerStatus {
	g.guard.Lock()
	defer g.guard.Unlock()
	out := g.stats
	out.Active = g.active
	if out.Active == "" {
		out.Active = "idle"
	}
	out.QueuedForeground = len(g.waiters)
	return out
}
