package schemacatalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type queuedTestSource struct {
	*fakeSource
	claims, finished, adopted int
	continuous, partial       bool
	completions               []bool
	audits                    []bool
	cancel                    context.CancelFunc
	finishContextErr          error
	finishDelay               time.Duration
}

func TestWorkTimeoutConfiguration(t *testing.T) {
	s := service(t, &fakeSource{}, &memoryRepo{}, jsonprofile.DefaultLimits())
	if s.workTimeout != 45*time.Second {
		t.Fatal("default work timeout", s.workTimeout)
	}
	configured, err := s.WithWorkTimeout(5 * time.Minute)
	if err != nil || configured.workTimeout != 5*time.Minute || s.workTimeout != 45*time.Second {
		t.Fatal("configured work timeout", configured, err)
	}
	for _, timeout := range []time.Duration{29 * time.Second, 10*time.Minute + time.Second} {
		if _, err = s.WithWorkTimeout(timeout); err == nil {
			t.Fatal("invalid work timeout", timeout)
		}
	}
}

type queuedPartialSnapshot struct {
	Snapshot
	pending bool
}

func (s *queuedPartialSnapshot) Walk(ctx context.Context, limit int64, visit func([]byte) error) (bool, error) {
	if s.pending {
		s.pending = false
		return false, ErrPending
	}
	return s.Snapshot.Walk(ctx, limit, visit)
}

func (s *queuedTestSource) Open(ctx context.Context, c jsonprofile.Collection) (Snapshot, error) {
	snap, err := s.fakeSource.Open(ctx, c)
	return &queuedPartialSnapshot{Snapshot: snap, pending: s.partial}, err
}

func (s *queuedTestSource) AdoptRefresh(context.Context, string, int) (string, error) {
	s.adopted++
	return "", nil
}
func (s *queuedTestSource) ClaimRefresh(_ context.Context, audit bool) (RefreshWork, bool, error) {
	s.claims++
	s.audits = append(s.audits, audit)
	if (s.continuous && s.finished == 17) || (!s.continuous && s.claims == 5) {
		s.cancel()
		return RefreshWork{}, false, nil
	}
	if !s.continuous && s.finished > 0 {
		return RefreshWork{}, false, nil
	}
	return RefreshWork{Collection: testCollection, Version: 1, Attempt: int64(s.claims)}, true, nil
}
func (s *queuedTestSource) FinishRefresh(ctx context.Context, _ RefreshWork, complete bool, delay time.Duration) error {
	s.finished++
	s.completions = append(s.completions, complete)
	s.finishContextErr, s.finishDelay = ctx.Err(), delay
	s.fakeSource.walkErr = nil
	return nil
}

func TestQueuedRefreshShutdownReleasesWithoutAcknowledging(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &queuedTestSource{fakeSource: &fakeSource{beforeWalk: cancel}, cancel: cancel}
	src.change(`{"v":1}`)
	s := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
	if err := s.Run(ctx, time.Millisecond, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if src.finished != 1 || src.completions[0] || src.finishContextErr != nil || src.finishDelay != 0 || src.closed != 1 {
		t.Fatalf("shutdown must release an unacknowledged claim using a live context: %+v", src)
	}
}

func TestQueuedRefreshIdlePartialAndAuditFairness(t *testing.T) {
	for _, mode := range []string{"idle", "partial", "busy", "incomplete"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			src := &queuedTestSource{fakeSource: &fakeSource{}, cancel: cancel, partial: mode == "partial", continuous: mode == "busy"}
			src.change(`{"v":1}`)
			if mode == "incomplete" {
				src.change(`{"v":1,"v":2}`)
			}
			s := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
			poll := time.Millisecond
			if mode == "busy" {
				// A sleep between successful claims cannot drain 17 turns
				// inside this test's one-second deadline.
				poll = 100 * time.Millisecond
			}
			err := s.Run(ctx, poll, func(_ jsonprofile.Collection, err error) { t.Errorf("worker error: %v", err) })
			if !errors.Is(err, context.Canceled) || src.adopted != 1 {
				t.Fatal(err, src.adopted)
			}
			if mode == "idle" && (src.closed != 1 || src.finished != 1) {
				t.Fatal("idle worker reopened unchanged cuts", src.closed, src.finished)
			}
			if mode == "partial" && (len(src.completions) != 1 || !src.completions[0] || src.closed != 1) {
				t.Fatal("checkpoint turns must finish on one cut before acknowledgement", src.completions, src.closed)
			}
			if mode == "busy" && (src.finished != 17 || !src.audits[15] || src.audits[14]) {
				t.Fatal("audit starvation", src.audits)
			}
			if mode == "incomplete" && (len(src.completions) != 1 || src.completions[0]) {
				t.Fatal("incomplete schema acknowledged", src.completions)
			}
		})
	}
}

type retainedTestSource struct {
	*queuedTestSource
	opened RefreshWork
}

func (s *retainedTestSource) Open(context.Context, jsonprofile.Collection) (Snapshot, error) {
	return nil, errors.New("queued job must not capture latest")
}
func (s *retainedTestSource) OpenRefresh(ctx context.Context, w RefreshWork) (Snapshot, error) {
	s.opened = w
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("unbounded retained job")
	}
	return s.queuedTestSource.Open(ctx, w.Collection)
}
func (*retainedTestSource) AbandonRefresh(context.Context, RefreshWork) error {
	return errors.New("worker must not abandon automatically")
}

func TestQueuedRefreshUsesJobSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	src := &retainedTestSource{queuedTestSource: &queuedTestSource{fakeSource: &fakeSource{}, cancel: cancel, partial: true}}
	src.change(`{"retained":true}`)
	svc := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
	if err := svc.Run(ctx, time.Millisecond, func(_ jsonprofile.Collection, err error) { t.Error(err) }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if src.opened.Collection != testCollection || src.opened.Version != 1 || src.opened.Attempt != 1 || src.finished != 1 || !src.completions[0] {
		t.Fatal("retained job not completed", src.opened, src.completions)
	}
}
