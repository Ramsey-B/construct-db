package lakerecords

import (
	"context"
	"os/exec"
	"sync"
	"time"
)

// QueryRuntimeOptions describes one same-host embedded-engine deployment. The
// private directory must be provisioned independently and mounted unchanged into
// replacement containers. Never use a disposable container layer for Directory.
type QueryRuntimeOptions struct {
	Directory, Domain string
	MaxChildren       int
	RecoveryInterval  time.Duration
	ObserveRecovery   func(QueryGuardRecovery, error) // Must return promptly; must not call Close.
}

// QueryRuntime ties guarded launches, bounded admission, automatic recovery and
// shutdown together. It supplies no query transport and launches only trusted
// local workers using NewProcessQueryReader or NewProcessAdmission, not arbitrary
// user/model commands. Built-in compactor descendants retain the guard but do not
// consume separate direct-child slots; unknown survivors stay protected at Close.
// Separate runtimes may share a directory/domain; capacity is per runtime, not a
// distributed lease. Each host needs its own domain and original local volume.
type QueryRuntime struct {
	mu       sync.Mutex
	a        *Admission
	guard    *QueryProcessGuard
	ctx      context.Context
	cancel   context.CancelFunc
	stopLoop context.CancelFunc
	loopDone chan struct{}
	done     chan struct{}
	active   sync.WaitGroup
	children int
	maximum  int
	closed   bool
	err      error
}

// StartQueryRuntime immediately starts recovery. It never provisions a missing
// directory, silently falls back to unguarded readers, or runs schema migrations.
// Admission.Init must already have been performed by explicit provisioning.
func StartQueryRuntime(ctx context.Context, a *Admission, options QueryRuntimeOptions) (*QueryRuntime, error) {
	if a == nil || options.MaxChildren < 1 || options.MaxChildren > 64 || options.RecoveryInterval < 20*time.Millisecond || options.RecoveryInterval > time.Minute {
		return nil, ErrEvidence
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g, err := OpenQueryProcessGuard(options.Directory, options.Domain)
	if err != nil {
		return nil, err
	}
	work, cancel := context.WithCancel(ctx)
	// Keep recovery alive until all supervised children have been reaped. A
	// canceled request/runtime context is not evidence that a reader has exited.
	loop, stopLoop := context.WithCancel(context.WithoutCancel(ctx))
	r := &QueryRuntime{a: a, guard: g, ctx: work, cancel: cancel, stopLoop: stopLoop, loopDone: make(chan struct{}), done: make(chan struct{}), maximum: options.MaxChildren}
	go func() {
		defer close(r.loopDone)
		_ = g.Run(loop, a, options.RecoveryInterval, options.ObserveRecovery)
	}()
	go func() {
		select {
		case <-work.Done():
			_ = r.Close()
		case <-r.done:
		}
	}()
	return r, nil
}

// Start rejects excess children before registering an owner or creating files;
// there is no unbounded waiting queue. A slot covers launch and reaping/cleanup.
// Caller owns command I/O, but must not call cmd.Start/Wait itself. Context and
// runtime cancellation both terminate and reap the exact supervised child.
func (r *QueryRuntime) Start(ctx context.Context, cmd *exec.Cmd) (*QueryProcess, error) {
	r.mu.Lock()
	if r.closed || r.ctx.Err() != nil {
		r.mu.Unlock()
		return nil, ErrQueryCut
	}
	if r.children >= r.maximum {
		r.mu.Unlock()
		return nil, ErrBackpressure
	}
	r.children++
	r.active.Add(1)
	r.mu.Unlock()
	work, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	finish := func() {
		stop()
		cancel()
		r.mu.Lock()
		r.children--
		r.mu.Unlock()
		r.active.Done()
	}
	p, err := r.a.StartQueryProcess(work, cmd, r.guard)
	if err != nil {
		finish()
		return p, err
	}
	go func() { _ = p.Wait(); finish() }()
	return p, nil
}

// Close stops new launches, cancels and reaps children, then stops recovery and
// closes the directory handle. Repeated/concurrent calls wait for the same drain.
// Unknown cleanup is left durably protected for the next runtime to reconcile;
// this never force-retires records merely to make shutdown complete.
func (r *QueryRuntime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		<-r.done
		return r.err
	}
	r.closed = true
	r.cancel()
	r.mu.Unlock()
	r.active.Wait()
	r.stopLoop()
	<-r.loopDone
	r.err = r.guard.Close()
	close(r.done)
	return r.err
}

// Done closes only after shutdown has drained child processes and the loop.
func (r *QueryRuntime) Done() <-chan struct{} { return r.done }
