package schemacatalog

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type parallelRefreshSource struct {
	*fakeSource
	mu       sync.Mutex
	pending  []jsonprofile.Collection
	finished chan struct{}
}

func (*parallelRefreshSource) AdoptRefresh(context.Context, string, int) (string, error) {
	return "", nil
}
func (s *parallelRefreshSource) ClaimRefresh(context.Context, bool) (RefreshWork, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return RefreshWork{}, false, nil
	}
	c := s.pending[0]
	s.pending = s.pending[1:]
	return RefreshWork{Collection: c, Version: 1, Attempt: 1}, true, nil
}
func (s *parallelRefreshSource) FinishRefresh(_ context.Context, _ RefreshWork, complete bool, _ time.Duration) error {
	if complete {
		s.finished <- struct{}{}
	}
	return nil
}

type blockingRefreshRepo struct {
	memoryRepo
	blocked, release, otherPublished chan struct{}
}

func (r *blockingRefreshRepo) Replace(ctx context.Context, v int64, p jsonprofile.Summary) (Generation, error) {
	if p.Source.Collection.CollectionID == "blocked" {
		close(r.blocked)
		select {
		case <-r.release:
		case <-ctx.Done():
			return Generation{}, ctx.Err()
		}
	}
	g, err := r.memoryRepo.Replace(ctx, v, p)
	if err == nil && p.Source.Collection.CollectionID == "other" {
		close(r.otherPublished)
	}
	return g, err
}

// A publication/control wait in one collection must not serialize another
// collection's job. This tests one shared service, independent claim completion
// and shutdown draining; native engine exclusivity remains a separate invariant.
func TestConcurrentQueuedRefreshOverlapsPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	source := &parallelRefreshSource{fakeSource: &fakeSource{}, pending: []jsonprofile.Collection{{TenantID: "tenant", CollectionID: "blocked"}, {TenantID: "tenant", CollectionID: "other"}}, finished: make(chan struct{}, 2)}
	source.change(`{"unfamiliar":1}`)
	repo := &blockingRefreshRepo{blocked: make(chan struct{}), release: make(chan struct{}), otherPublished: make(chan struct{})}
	s := service(t, source, repo, jsonprofile.DefaultLimits())
	done := make(chan error, 2)
	start := func() { go func() { done <- s.Run(ctx, time.Millisecond, nil) }() }
	start()
	select {
	case <-repo.blocked:
	case <-ctx.Done():
		t.Fatal("first publication did not start")
	}
	start()
	select {
	case <-repo.otherPublished:
	case <-ctx.Done():
		t.Fatal("unrelated refresh blocked on publication")
	}
	close(repo.release)
	for i := 0; i < 2; i++ {
		select {
		case <-source.finished:
		case <-ctx.Done():
			t.Fatal("claim completion did not drain")
		}
	}
	cancel()
	for i := 0; i < 2; i++ {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	for _, c := range []jsonprofile.Collection{{TenantID: "tenant", CollectionID: "blocked"}, {TenantID: "tenant", CollectionID: "other"}} {
		g, err := repo.Load(context.Background(), c)
		if err != nil || g.Require(g.Profile.Source) != nil || g.Profile.RecordsSeen != 1 {
			t.Fatal("incomplete concurrent schema", g.Revision, err)
		}
	}
}
