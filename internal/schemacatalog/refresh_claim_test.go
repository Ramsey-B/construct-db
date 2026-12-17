package schemacatalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Simulate a checkpointed source that needs several turns. Each open captures
// immutable bytes while the backing collection changes between those turns.
type claimSource struct {
	*fakeSource
	opens, turns, closes int
	needed               int
	closeErr             error
	cancel               context.CancelFunc
}
type claimSnapshot struct {
	Snapshot
	owner *claimSource
	turns int
}

type budgetYieldSnapshot struct{ Snapshot }

func (s budgetYieldSnapshot) Walk(context.Context, int64, func([]byte) error) (bool, error) {
	return false, inferencePageYield()
}

func (s *claimSource) Open(ctx context.Context, c jsonprofile.Collection) (Snapshot, error) {
	s.opens++
	snap, err := s.fakeSource.Open(ctx, c)
	return &claimSnapshot{Snapshot: snap, owner: s}, err
}
func (s *claimSnapshot) Walk(ctx context.Context, limit int64, visit func([]byte) error) (bool, error) {
	s.turns++
	s.owner.turns++
	s.owner.change(`{"later":true}`)
	if s.owner.cancel != nil {
		s.owner.cancel()
	}
	if s.turns < s.owner.needed {
		return false, ErrPending
	}
	return s.Snapshot.Walk(ctx, limit, visit)
}
func (s *claimSnapshot) Close() error {
	s.owner.closes++
	return errors.Join(s.Snapshot.Close(), s.owner.closeErr)
}

func TestRefreshClaimKeepsCapturedSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// Regression: the initial 128-turn guard restarted growing inventories.
	src := &claimSource{fakeSource: &fakeSource{}, needed: 300}
	src.change(`{"original":1}`)
	repo := &memoryRepo{}
	svc := service(t, src, repo, jsonprofile.DefaultLimits())
	g, err := svc.refresh(ctx, testCollection, true)
	if err != nil || !g.Profile.Complete || g.Profile.Source.Snapshot != "1" || src.opens != 1 || src.turns != 300 || src.closes != 1 {
		t.Fatalf("captured claim: %+v %v %+v", g, err, src)
	}
	// The next claim must observe the newer source, never acknowledge it with the
	// completed older generation. Normal generation/field checks remain intact.
	next, err := svc.refresh(ctx, testCollection, true)
	if err != nil || next.Revision != g.Revision+1 || next.Profile.Source == g.Profile.Source || src.opens != 2 || src.closes != 2 {
		t.Fatal("new source not refreshed", next, err)
	}
}

func TestRefreshClaimBoundsAndCleanup(t *testing.T) {
	for _, mode := range []string{"public-single-turn", "bounded-pending", "cancel", "close-error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			src := &claimSource{fakeSource: &fakeSource{}, needed: 1 << 30}
			src.change(`{"v":1}`)
			if mode == "cancel" {
				src.cancel = cancel
			}
			if mode == "close-error" {
				src.needed = 1
				src.closeErr = errors.New("release failed")
			}
			svc := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
			var g Generation
			var err error
			if mode == "public-single-turn" {
				g, err = svc.Refresh(ctx, testCollection)
			} else {
				g, err = svc.refresh(ctx, testCollection, true)
			}
			if err == nil || g.Revision != 0 || src.opens != 1 || src.closes != 1 {
				t.Fatal("unfinished or failed claim escaped", g, err, src)
			}
			if mode == "bounded-pending" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(src.turns, err)
			}
			if mode == "public-single-turn" && src.turns != 1 {
				t.Fatal("public checkpoint budget changed")
			}
			if mode == "cancel" && (src.turns != 1 || !errors.Is(err, context.Canceled)) {
				t.Fatal("cancellation ignored", err)
			}
		})
	}
}

func TestRefreshClaimRequiresDeadline(t *testing.T) {
	src := &claimSource{fakeSource: &fakeSource{}, needed: 1}
	svc := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
	if _, err := svc.refresh(context.Background(), testCollection, true); err == nil || src.opens != 0 {
		t.Fatal("unbounded claim admitted", err)
	}
}

func TestRefreshClaimReturnsIntentionalPageBudgetYield(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	src := &claimSource{fakeSource: &fakeSource{}, needed: 1}
	src.change(`{"v":1}`)
	svc := service(t, src, &memoryRepo{}, jsonprofile.DefaultLimits())
	open := func(ctx context.Context, c jsonprofile.Collection) (Snapshot, error) {
		snap, err := src.Open(ctx, c)
		return budgetYieldSnapshot{Snapshot: snap}, err
	}
	if _, err := svc.refreshOpened(ctx, testCollection, true, open); !errors.Is(err, errInferencePageBudget) || src.turns != 0 || src.closes != 1 {
		t.Fatal("intentional page-budget yield was not returned promptly", err, src.turns, src.closes)
	}
}
