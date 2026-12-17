package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type observedAuditSource struct {
	*queuedTestSource
	observations int
	observeErr   error
}

func (s *observedAuditSource) ObserveSource(_ context.Context, c jsonprofile.Collection) (jsonprofile.Source, error) {
	s.observations++
	return jsonprofile.Source{Collection: c, Slice: "current", Snapshot: fmt.Sprint(s.revision)}, s.observeErr
}

func (s *observedAuditSource) ClaimRefresh(ctx context.Context, audit bool) (RefreshWork, bool, error) {
	w, found, err := s.queuedTestSource.ClaimRefresh(ctx, audit)
	w.Audit = true
	return w, found, err
}

type auditHeaderRepo struct {
	*memoryRepo
	Reader
	DiscoveryPublisher
	header Generation
	ready  bool
	err    error
}

func (r *auditHeaderRepo) Header(context.Context, jsonprofile.Collection) (Generation, error) {
	return r.header, r.err
}

func (r *auditHeaderRepo) DiscoveryReady(context.Context, jsonprofile.Collection, int64) (bool, error) {
	return r.ready, nil
}

func TestQueuedAuditReusesCompleteMetadataWithoutOpeningData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	fake := &fakeSource{}
	fake.change(`{"key":"arbitrary","nested":[{"value":9007199254740993}]}`)
	base := &memoryRepo{}
	g, err := service(t, fake, base, jsonprofile.DefaultLimits()).Refresh(ctx, testCollection)
	if err != nil {
		t.Fatal(err)
	}
	source := &observedAuditSource{queuedTestSource: &queuedTestSource{fakeSource: fake, cancel: cancel}}
	repo := &auditHeaderRepo{memoryRepo: base, header: g, ready: true}
	s := service(t, source, repo, jsonprofile.DefaultLimits())
	if err = s.Run(ctx, time.Millisecond, func(_ jsonprofile.Collection, err error) { t.Error(err) }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if source.observations != 1 || fake.closed != 1 || fake.walks != 1 || source.finished != 1 || !source.completions[0] {
		t.Fatal("audit reopened or failed to acknowledge complete metadata", source.observations, fake.closed, fake.walks, source.completions)
	}
	if got, err := base.Load(context.Background(), testCollection); err != nil || got.Revision != g.Revision {
		t.Fatal("audit republished schema", got, err)
	}
}

func TestAuditReuseRefusesDriftUpgradesIncompleteAndErrors(t *testing.T) {
	ctx := context.Background()
	fake := &fakeSource{}
	fake.change(`{"key":"value"}`)
	base := &memoryRepo{}
	g, err := service(t, fake, base, jsonprofile.DefaultLimits()).Refresh(ctx, testCollection)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("catalog unavailable")
	for _, mode := range []string{"dirty", "source", "limits", "algorithm", "incomplete", "discovery", "missing", "catalog_error", "header_error"} {
		t.Run(mode, func(t *testing.T) {
			source := &observedAuditSource{queuedTestSource: &queuedTestSource{fakeSource: fake}}
			repo := &auditHeaderRepo{memoryRepo: base, header: g, ready: true}
			work := RefreshWork{Collection: testCollection, Version: 1, Attempt: 1, Audit: true}
			s := service(t, source, repo, jsonprofile.DefaultLimits())
			switch mode {
			case "dirty":
				work.Audit = false
			case "source":
				repo.header.Profile.Source.Snapshot = "other"
			case "limits":
				s.limits.Depth++
			case "algorithm":
				repo.header.Profile.Version = "old"
			case "incomplete":
				repo.header.Profile.Complete = false
			case "discovery":
				repo.ready = false
			case "missing":
				repo.err = ErrNotFound
			case "catalog_error":
				source.observeErr = failure
			case "header_error":
				repo.err = failure
			}
			_, reused, err := s.reuseAudit(ctx, work)
			if reused || (mode == "catalog_error" || mode == "header_error") != errors.Is(err, failure) {
				t.Fatal("unqualified audit reuse", reused, err)
			}
		})
	}
}
