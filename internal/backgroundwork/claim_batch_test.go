package backgroundwork

import (
	"context"
	"errors"
	"testing"
	"time"
)

type batchClaimStore struct {
	*fakeStore
	related []Claim
}

func (s *batchClaimStore) ClaimRelated(context.Context, Claim, time.Duration, int) ([]Claim, error) {
	return s.related, nil
}

type scopedTestHandler struct {
	*testHandler
	closed bool
	size   int
}

func (h *scopedTestHandler) WithClaimBatch(ctx context.Context, c []Claim) (context.Context, func()) {
	h.size = len(c)
	return ctx, func() { h.closed = true }
}

func TestRunnerClaimBatchIsolationAndCleanup(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		first := validClaim(t)
		second := first
		second.Spec.Target = "other"
		second.JobID, _ = second.Spec.ID()
		second.LeaseToken = "independent"
		s := &batchClaimStore{fakeStore: &fakeStore{claim: first, found: true}, related: []Claim{second}}
		ctx, cancel := context.WithCancel(context.Background())
		h := &scopedTestHandler{testHandler: &testHandler{kind: first.Spec.Kind, version: first.Spec.HandlerVersion}}
		h.step = func(context.Context, Claim, Budget) (StepResult, Usage, error) {
			if h.closed {
				t.Fatal("step outlived scope")
			}
			if cancelEarly {
				cancel()
				return StepResult{}, Usage{}, context.Canceled
			}
			if h.calls == 1 {
				return StepResult{}, Usage{}, errors.New("isolated member failure")
			}
			return Complete("second-done"), Usage{}, nil
		}
		err := baseRunner(s, h).RunOnce(ctx)
		cancel()
		if !h.closed || h.size != 2 {
			t.Fatal("scope not closed", h)
		}
		if cancelEarly {
			if !errors.Is(err, context.Canceled) || h.calls != 1 {
				t.Fatal(err, h.calls)
			}
			if s.transitions[len(s.transitions)-1].kind != "release" {
				t.Fatal("unstarted lease leaked")
			}
		} else {
			if err != nil || h.calls != 2 || len(s.transitions) != 2 || s.transitions[0].kind != "retry" || s.transitions[1].kind != "complete" {
				t.Fatal(err, h.calls, s.transitions)
			}
		}
	}
}

func TestRunnerClaimBatchRejectsMixedAuthority(t *testing.T) {
	first := validClaim(t)
	other := first
	other.Spec.Tenant = "other"
	other.JobID, _ = other.Spec.ID()
	s := &batchClaimStore{fakeStore: &fakeStore{claim: first, found: true}, related: []Claim{other}}
	h := &scopedTestHandler{testHandler: &testHandler{kind: first.Spec.Kind, version: first.Spec.HandlerVersion}}
	if err := baseRunner(s, h).RunOnce(context.Background()); !errors.Is(err, ErrInvalidClaim) || h.calls != 0 || len(s.transitions) != 2 {
		t.Fatal(err, h.calls, s.transitions)
	}
}
