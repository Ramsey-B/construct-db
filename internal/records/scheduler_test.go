package records

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func awaitGate(t *testing.T, g *storeGate, predicate func(SchedulerStatus) bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if predicate(g.Status()) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("scheduler did not reach expected state: %+v", g.Status())
}

func TestSchedulerForegroundFIFOAndBackgroundDeferral(t *testing.T) {
	var g storeGate
	ctx, err := g.Background(context.Background(), "maintenance", false)
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan int, 2)
	release := make(chan struct{})
	for i := 0; i < 2; i++ {
		i := i
		go func() {
			if err := g.Foreground(context.Background()); err != nil {
				t.Error(err)
				return
			}
			order <- i
			<-release
			g.Unlock()
		}()
		awaitGate(t, &g, func(st SchedulerStatus) bool { return st.QueuedForeground == i+1 })
	}
	if ctx.Err() != nil {
		t.Fatal("maintenance was interrupted")
	}
	if _, err = g.Background(context.Background(), "flush", false); !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	g.Unlock()
	if n := <-order; n != 0 {
		t.Fatalf("not FIFO: %d", n)
	}
	if _, err = g.Background(context.Background(), "optimizer", true); !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	release <- struct{}{}
	if n := <-order; n != 1 {
		t.Fatalf("not FIFO: %d", n)
	}
	release <- struct{}{}
	awaitGate(t, &g, func(st SchedulerStatus) bool { return st.Active == "idle" })
	if st := g.Status(); st.ForegroundAdmitted != 2 || st.BackgroundDeferred != 2 {
		t.Fatal(st)
	}
}

func TestSchedulerCancelsWaitingRequestsAndCapsQueue(t *testing.T) {
	var g storeGate
	g.Lock()
	ctx, cancel := context.WithCancel(context.Background())
	results := make(chan error, maxForegroundWaiters)
	for i := 0; i < maxForegroundWaiters; i++ {
		go func() {
			err := g.Foreground(ctx)
			if err == nil {
				g.Unlock()
			}
			results <- err
		}()
	}
	awaitGate(t, &g, func(st SchedulerStatus) bool { return st.QueuedForeground == maxForegroundWaiters })
	assertCode(t, g.Foreground(context.Background()), "server_busy")
	cancel()
	for i := 0; i < maxForegroundWaiters; i++ {
		if err := <-results; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if st := g.Status(); st.QueuedForeground != 0 || st.ForegroundRejected != 1 || st.ForegroundCanceled != 128 {
		t.Fatal(st)
	}
	g.Unlock()
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if err := g.Foreground(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if g.Status().Active != "idle" {
		t.Fatal("cancelled caller took ownership")
	}
}

func TestSchedulerOptimizerYieldsButForegroundDoesNot(t *testing.T) {
	var g storeGate
	work, err := g.Background(context.Background(), "optimizer", true)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		err := g.Foreground(context.Background())
		if err == nil {
			g.Unlock()
		}
		done <- err
	}()
	select {
	case <-work.Done():
	case <-time.After(time.Second):
		t.Fatal("optimizer wasn't cancelled")
	}
	if !errors.Is(context.Cause(work), ErrBackgroundDeferred) {
		t.Fatal(context.Cause(work))
	}
	g.Unlock()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if st := g.Status(); st.Active != "idle" || st.OptimizerInterruptions != 1 {
		t.Fatal(st)
	}
	foreground, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err = g.Foreground(foreground); err != nil {
		t.Fatal(err)
	}
	go func() {
		err := g.Foreground(context.Background())
		if err == nil {
			g.Unlock()
		}
		done <- err
	}()
	awaitGate(t, &g, func(st SchedulerStatus) bool { return st.QueuedForeground == 1 })
	if foreground.Err() != nil {
		t.Fatal("foreground owner was preempted")
	}
	g.Unlock()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSchedulerGrantCancellationRace(t *testing.T) {
	var g storeGate
	for i := 0; i < 100; i++ {
		g.Lock()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			err := g.Foreground(ctx)
			if err == nil {
				g.Unlock()
			}
			done <- err
		}()
		awaitGate(t, &g, func(st SchedulerStatus) bool { return st.QueuedForeground == 1 })
		var race sync.WaitGroup
		race.Add(2)
		go func() { defer race.Done(); cancel() }()
		go func() { defer race.Done(); g.Unlock() }()
		race.Wait()
		err := <-done
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if st := g.Status(); st.Active != "idle" || st.QueuedForeground != 0 {
			t.Fatal(st)
		}
	}
}

func TestSchedulerCanceledStoreOperationsDoNotExecute(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"value":"original"}`)
	if _, err := s.mu.Background(context.Background(), "flush", false); err != nil {
		t.Fatal(err)
	}
	ops := []func(context.Context) error{
		func(ctx context.Context) error {
			_, err := s.Write(ctx, "t", []Input{{RecordID: "r", Data: []byte(`{"value":"changed"}`)}}, false, "")
			return err
		},
		func(ctx context.Context) error { _, err := s.Get(ctx, "t", "r"); return err },
		func(ctx context.Context) error {
			_, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
			return err
		},
		func(ctx context.Context) error { _, err := s.ValidateQuery(ctx, planCount(nil)); return err },
		func(ctx context.Context) error { _, err := s.ExecuteQuery(ctx, planCount(nil)); return err },
		func(ctx context.Context) error { _, err := s.Status(ctx); return err },
		s.Ping,
	}
	for _, op := range ops {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		err := op(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	if _, err := s.Flush(context.Background(), ExportConfig{Destination: cfg.Destination, MaxRows: 100, MaxBytes: 100000}); !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	if err := s.Maintain(context.Background(), cfg); !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	if err := s.Optimize(context.Background()); !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	s.mu.Unlock()
	r, err := s.Get(context.Background(), "t", "r")
	if err != nil || string(r.Data) != `{"value":"original"}` || r.Revision != 1 {
		t.Fatalf("cancelled write was applied: %+v %v", r, err)
	}
	archive(t, s, cfg) // Deferred archival resumes normally without losing data.
}

func TestSchedulerOptimizerDatabaseCancellationAndRetry(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"value":"present"}`)
	archive(t, s, cfg)
	p := planCount(leaf(fieldsByPath(t, s, "t")[`$["value"]`], "eq", `"absent"`))
	train(t, s, p)
	// Hold the sole SQL connection so the real worker blocks in a cancellable
	// database operation, not in a synthetic sleep. No production test hooks.
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	optimized := make(chan error, 1)
	go func() { optimized <- s.Optimize(context.Background()) }()
	awaitGate(t, &s.mu, func(st SchedulerStatus) bool { return st.Active == "optimizer" })
	read := make(chan error, 1)
	go func() { _, err := s.Get(context.Background(), "t", "r"); read <- err }()
	select {
	case err = <-optimized:
	case <-time.After(3 * time.Second):
		t.Fatal("optimizer did not yield")
	}
	if !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err = <-read; err != nil {
		t.Fatal(err)
	}
	st, err := s.Status(context.Background())
	if err != nil || st.Optimizer.Summaries != 0 || st.Optimizer.LastError != "" || st.Scheduler.OptimizerInterruptions != 1 {
		t.Fatalf("interruption corrupted status: %+v %v", st, err)
	}
	optimizePasses(t, s, 1)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 || *out.Count != 0 {
		t.Fatal("retry failed", out)
	}
}

func TestSchedulerGraceDoesNotInterruptForAbandonedRequests(t *testing.T) {
	var g storeGate
	work, err := g.Background(context.Background(), "optimizer", true)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	if err = g.Foreground(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(2 * optimizerYieldGrace)
	if work.Err() != nil || g.Status().OptimizerInterruptions != 0 {
		t.Fatal("abandoned request interrupted useful work")
	}
	g.Unlock()
	work, err = g.Background(context.Background(), "optimizer", true)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		err := g.Foreground(context.Background())
		if err == nil {
			g.Unlock()
		}
		done <- err
	}()
	awaitGate(t, &g, func(st SchedulerStatus) bool { return st.QueuedForeground == 1 })
	g.Unlock()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if errors.Is(context.Cause(work), ErrBackgroundDeferred) || g.Status().OptimizerInterruptions != 0 {
		t.Fatal("short build was unnecessarily interrupted")
	}
}
