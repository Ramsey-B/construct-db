package backgroundwork

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

type transition struct {
	kind   string
	result StepResult
	usage  Usage
	delay  time.Duration
	reason string
}

type fakeStore struct {
	mu           sync.Mutex
	claim        Claim
	found        bool
	claimCalls   int
	transitions  []transition
	staleRelease bool
}

func (s *fakeStore) Claim(context.Context, time.Duration) (Claim, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claimCalls++
	return s.claim, s.found, nil
}

func (s *fakeStore) add(v transition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transitions = append(s.transitions, v)
}

func (s *fakeStore) Complete(_ context.Context, _ Claim, r StepResult, u Usage) error {
	s.add(transition{kind: "complete", result: r, usage: u})
	return nil
}

func (s *fakeStore) Retry(_ context.Context, _ Claim, d time.Duration, u Usage, reason string) error {
	s.add(transition{kind: "retry", delay: d, usage: u, reason: reason})
	return nil
}

func (s *fakeStore) Checkpoint(_ context.Context, _ Claim, r StepResult, u Usage) error {
	s.add(transition{kind: "checkpoint", result: r, usage: u})
	return nil
}

func (s *fakeStore) Fail(_ context.Context, _ Claim, f Failure, u Usage) error {
	s.add(transition{kind: "fail", reason: f.Reason, usage: u})
	return nil
}

func (s *fakeStore) Release(_ context.Context, _ Claim, r Release) error {
	s.add(transition{kind: "release", delay: r.RetryAfter, reason: r.Reason})
	if s.staleRelease {
		return ErrStaleClaim
	}
	return nil
}

type testHandler struct {
	kind    string
	version uint32
	calls   int
	step    func(context.Context, Claim, Budget) (StepResult, Usage, error)
}

func (h *testHandler) Kind() string    { return h.kind }
func (h *testHandler) Version() uint32 { return h.version }
func (h *testHandler) Step(ctx context.Context, c Claim, b Budget) (StepResult, Usage, error) {
	h.calls++
	return h.step(ctx, c, b)
}

type testPolicy struct {
	admission Admission
	err       error
	calls     int
}

func (p *testPolicy) Admit(context.Context, Claim, Budget) (Admission, error) {
	p.calls++
	return p.admission, p.err
}

func validSpec() JobSpec {
	return JobSpec{
		Tenant:         "tenant-a",
		Kind:           "discover",
		HandlerVersion: 2,
		Target:         "collection/devices",
		Inputs: []Revision{
			{Name: "schema", Value: "42"},
			{Name: "source", Value: "snapshot-19"},
		},
		PolicyRevision: "policy-3",
		Required: Budget{
			WallTime:      20 * time.Millisecond,
			ScanBytes:     10,
			MetadataReads: 1,
			OutputBytes:   5,
		},
	}
}

func validClaim(t *testing.T) Claim {
	t.Helper()
	spec := validSpec()
	id, err := spec.ID()
	if err != nil {
		t.Fatal(err)
	}
	return Claim{
		JobID:         id,
		Spec:          spec,
		Attempt:       7,
		LeaseToken:    "lease-7",
		Retries:       1,
		CheckpointRef: "checkpoint/previous",
	}
}

func baseRunner(store Store, handler Handler) Runner {
	return Runner{
		Store:          store,
		Handlers:       []Handler{handler},
		Budget:         Budget{WallTime: time.Second, ScanBytes: 100, MetadataReads: 10, OutputBytes: 100},
		Lease:          time.Minute,
		StepTimeout:    time.Second,
		PollInterval:   5 * time.Millisecond,
		CleanupTimeout: time.Second,
		MaxRetries:     3,
		BaseBackoff:    10 * time.Millisecond,
		MaxBackoff:     time.Second,
	}
}

func TestRunnerPollsOnlyWhenIdle(t *testing.T) {
	for _, busy := range []bool{true, false} {
		t.Run(fmt.Sprint(busy), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			s := &fakeStore{claim: validClaim(t), found: busy}
			h := &testHandler{kind: "discover", version: 2}
			h.step = func(context.Context, Claim, Budget) (StepResult, Usage, error) {
				if h.calls == 3 {
					cancel()
				}
				return Complete("done"), Usage{}, nil
			}
			r := baseRunner(s, h)
			r.PollInterval = 10 * time.Second
			if !busy {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 30*time.Millisecond)
				defer stop()
			}
			if e := r.Run(ctx); !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) {
				t.Fatal(e)
			}
			if busy && h.calls != 3 {
				t.Fatal("slept despite ready work", h.calls)
			}
			if !busy && s.claimCalls != 1 {
				t.Fatal("idle busy loop", s.claimCalls)
			}
		})
	}
}

func TestJobSpecRejectsInvalidDurableIdentity(t *testing.T) {
	tests := []struct {
		name string
		edit func(*JobSpec)
	}{
		{"tenant", func(s *JobSpec) { s.Tenant = "" }},
		{"kind", func(s *JobSpec) { s.Kind = "" }},
		{"version", func(s *JobSpec) { s.HandlerVersion = 0 }},
		{"target", func(s *JobSpec) { s.Target = "" }},
		{"policy", func(s *JobSpec) { s.PolicyRevision = "" }},
		{"inputs", func(s *JobSpec) { s.Inputs = nil }},
		{"duplicate input", func(s *JobSpec) { s.Inputs[1].Name = s.Inputs[0].Name }},
		{"empty revision", func(s *JobSpec) { s.Inputs[0].Value = "" }},
		{"negative budget", func(s *JobSpec) { s.Required.ScanBytes = -1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := validSpec()
			tt.edit(&spec)
			if err := spec.Validate(); !errors.Is(err, ErrInvalidSpec) {
				t.Fatalf("Validate() error = %v, want ErrInvalidSpec", err)
			}
			if _, err := spec.ID(); !errors.Is(err, ErrInvalidSpec) {
				t.Fatalf("ID() error = %v, want ErrInvalidSpec", err)
			}
		})
	}

	a := validSpec()
	b := validSpec()
	b.Inputs[0], b.Inputs[1] = b.Inputs[1], b.Inputs[0]
	aID, _ := a.ID()
	bID, _ := b.ID()
	if aID != bID {
		t.Fatal("identity changed when revision order changed")
	}
	b.Inputs[0].Value = "changed"
	bID, _ = b.ID()
	if aID == bID {
		t.Fatal("identity did not change with durable input revision")
	}
}

func TestRunnerReleasesHandlerMismatch(t *testing.T) {
	store := &fakeStore{claim: validClaim(t), found: true}
	handler := &testHandler{kind: "discover", version: 1, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
		t.Fatal("mismatched handler ran")
		return StepResult{}, Usage{}, nil
	}}
	err := baseRunner(store, handler).RunOnce(context.Background())
	if !errors.Is(err, ErrHandlerMismatch) {
		t.Fatalf("RunOnce() error = %v, want ErrHandlerMismatch", err)
	}
	if len(store.transitions) != 1 || store.transitions[0].kind != "release" {
		t.Fatalf("transitions = %#v, want one release", store.transitions)
	}
}

func TestRunnerRefusesBudgetBeforeHandler(t *testing.T) {
	store := &fakeStore{claim: validClaim(t), found: true}
	handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
		t.Fatal("handler ran without its required budget")
		return StepResult{}, Usage{}, nil
	}}
	runner := baseRunner(store, handler)
	runner.Budget.ScanBytes = 9
	err := runner.RunOnce(context.Background())
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("RunOnce() error = %v, want ErrBudgetExceeded", err)
	}
	if handler.calls != 0 || len(store.transitions) != 1 || store.transitions[0].kind != "release" {
		t.Fatalf("handler calls = %d, transitions = %#v", handler.calls, store.transitions)
	}
}

func TestRunnerCompletePersistsResultReferences(t *testing.T) {
	store := &fakeStore{claim: validClaim(t), found: true}
	handler := &testHandler{kind: "discover", version: 2, step: func(_ context.Context, got Claim, budget Budget) (StepResult, Usage, error) {
		if got.CheckpointRef != "checkpoint/previous" || !budget.Covers(got.Spec.Required) {
			t.Fatalf("claim or budget not passed to handler: %#v %#v", got, budget)
		}
		return Complete("proposal/12", "evidence/99"), Usage{ScanBytes: 40, MetadataReads: 2, OutputBytes: 20}, nil
	}}
	if err := baseRunner(store, handler).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.transitions) != 1 || store.transitions[0].kind != "complete" {
		t.Fatalf("transitions = %#v", store.transitions)
	}
	got := store.transitions[0]
	if len(got.result.ResultRefs) != 2 || got.result.ResultRefs[0] != "proposal/12" ||
		got.usage.ScanBytes != 40 || got.usage.WallTime <= 0 {
		t.Fatalf("complete transition = %#v", got)
	}
}

func TestRunnerRetryBackoffAndExhaustion(t *testing.T) {
	t.Run("retry", func(t *testing.T) {
		claim := validClaim(t)
		claim.Retries = 1
		store := &fakeStore{claim: claim, found: true}
		handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
			return Retry(time.Millisecond), Usage{}, nil
		}}
		if err := baseRunner(store, handler).RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(store.transitions) != 1 || store.transitions[0].kind != "retry" ||
			store.transitions[0].delay != 20*time.Millisecond {
			t.Fatalf("transitions = %#v", store.transitions)
		}
	})

	t.Run("exhausted", func(t *testing.T) {
		claim := validClaim(t)
		claim.Retries = 3
		store := &fakeStore{claim: claim, found: true}
		handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
			return StepResult{}, Usage{}, errors.New("provider unavailable")
		}}
		if err := baseRunner(store, handler).RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(store.transitions) != 1 || store.transitions[0].kind != "fail" {
			t.Fatalf("transitions = %#v", store.transitions)
		}
	})
}

func TestRunnerPersistsCheckpointWithoutConsumingRetry(t *testing.T) {
	store := &fakeStore{claim: validClaim(t), found: true}
	handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
		return Checkpoint("checkpoint/next", 50*time.Millisecond), Usage{MetadataReads: 1}, nil
	}}
	if err := baseRunner(store, handler).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.transitions) != 1 || store.transitions[0].kind != "checkpoint" ||
		store.transitions[0].result.CheckpointRef != "checkpoint/next" {
		t.Fatalf("transitions = %#v", store.transitions)
	}
}

func TestRunnerPausePolicySkipsHandler(t *testing.T) {
	store := &fakeStore{claim: validClaim(t), found: true}
	handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
		t.Fatal("paused handler ran")
		return StepResult{}, Usage{}, nil
	}}
	policy := &testPolicy{admission: Admission{Status: AdmissionPause, ResumeAfter: 30 * time.Millisecond, Reason: "foreground pressure"}}
	runner := baseRunner(store, handler)
	runner.Policy = policy
	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if policy.calls != 1 || handler.calls != 0 || len(store.transitions) != 1 ||
		store.transitions[0].kind != "release" || store.transitions[0].delay != 30*time.Millisecond {
		t.Fatalf("policy calls=%d handler calls=%d transitions=%#v", policy.calls, handler.calls, store.transitions)
	}
}

func TestStaleReleaseDoesNotHideMismatchOrCancellation(t *testing.T) {
	t.Run("mismatch", func(t *testing.T) {
		store := &fakeStore{claim: validClaim(t), found: true, staleRelease: true}
		handler := &testHandler{kind: "other", version: 1, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
			return Complete(), Usage{}, nil
		}}
		err := baseRunner(store, handler).RunOnce(context.Background())
		if !errors.Is(err, ErrHandlerMismatch) || !errors.Is(err, ErrStaleClaim) {
			t.Fatalf("RunOnce() error = %v, want mismatch and stale claim", err)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		store := &fakeStore{claim: validClaim(t), found: true, staleRelease: true}
		started := make(chan struct{})
		handler := &testHandler{kind: "discover", version: 2, step: func(ctx context.Context, _ Claim, _ Budget) (StepResult, Usage, error) {
			close(started)
			<-ctx.Done()
			return StepResult{}, Usage{}, ctx.Err()
		}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- baseRunner(store, handler).RunOnce(ctx) }()
		<-started
		cancel()
		err := <-done
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrStaleClaim) {
			t.Fatalf("RunOnce() error = %v, want canceled and stale claim", err)
		}
		if len(store.transitions) != 1 || store.transitions[0].kind != "release" {
			t.Fatalf("transitions = %#v", store.transitions)
		}
	})
}

func TestRunReturnsContextCancellation(t *testing.T) {
	store := &fakeStore{}
	handler := &testHandler{kind: "discover", version: 2, step: func(context.Context, Claim, Budget) (StepResult, Usage, error) {
		return Complete(), Usage{}, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- baseRunner(store, handler).Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for {
		store.mu.Lock()
		calls := store.claimCalls
		store.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Run did not poll store")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
}
