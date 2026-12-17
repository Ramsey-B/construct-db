package schemacatalog

import (
	"context"
	"errors"
	"reflect"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// RefreshWork is scheduling evidence, not schema or query authority. Version
// identifies requested work; Attempt fences completion after a lease is reclaimed.
type RefreshWork struct {
	Collection       jsonprofile.Collection
	Version, Attempt int64
	Audit            bool // Idle audit only; never a retained inference job.
}

// RefreshQueue is an optional source capability. Ordinary committed changes must
// durably request work. Adoption and periodic audits provide bounded recovery for
// old enrollment, missed signals and profiler/limit upgrades. Failed/partial turns
// remain pending. Completing v must never acknowledge a newer requested version.
type RefreshQueue interface {
	AdoptRefresh(context.Context, string, int) (string, error)
	ClaimRefresh(context.Context, bool) (RefreshWork, bool, error) // prefer due audit
	FinishRefresh(context.Context, RefreshWork, bool, time.Duration) error
}

// RefreshSource optionally retains a job-owned immutable source across claims.
// ClaimRefresh must return the retained job's original Version, not the latest
// requested version. Close ends only the attempt; FinishRefresh(complete=true)
// atomically acknowledges that version and releases retention. AbandonRefresh
// explicitly discards an unsuccessful job without acknowledging any work.
// Implementations must fence all three operations against stale attempts.
type RefreshSource interface {
	OpenRefresh(context.Context, RefreshWork) (Snapshot, error)
	AbandonRefresh(context.Context, RefreshWork) error
}

// A queued snapshot may yield at a saved checkpoint to a newer publication.
// Implementations retire only this attempt's job and leave the request pending.
type RefreshCheckpointSnapshot interface {
	SupersedeRefresh(context.Context) (bool, error)
}

var errRefreshSuperseded = errors.New("schema refresh yielded to a newer publication")

// SourceObserver reads current catalog identity without acquiring a data reader.
// It grants no execution authority; changed sources still require protected inference.
type SourceObserver interface {
	ObserveSource(context.Context, jsonprofile.Collection) (jsonprofile.Source, error)
}

func (s *Service) reuseAudit(ctx context.Context, w RefreshWork) (Generation, bool, error) {
	observer, observed := s.source.(SourceObserver)
	repo, bounded := s.repo.(Reader)
	if !w.Audit || !observed || !bounded {
		return Generation{}, false, nil
	}
	g, err := repo.Header(ctx, w.Collection)
	if errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotReady) {
		return Generation{}, false, nil
	}
	if err != nil {
		return Generation{}, false, err
	}
	if g.Revision <= 0 || !g.Profile.Complete || g.Profile.Version != jsonprofile.Version ||
		!reflect.DeepEqual(g.Profile.Limits, s.limits) || needsFieldRangeUpgrade(g.Profile) || needsPopulationUpgrade(g.Profile) {
		return Generation{}, false, nil
	}
	id, err := observer.ObserveSource(ctx, w.Collection)
	if err != nil {
		return Generation{}, false, err
	}
	if id.Collection != w.Collection || id != g.Profile.Source {
		return Generation{}, false, nil
	}
	if publisher, ok := s.repo.(DiscoveryPublisher); ok {
		ready, err := publisher.DiscoveryReady(ctx, w.Collection, g.Revision)
		if err != nil || !ready {
			return Generation{}, false, err
		}
	}
	return g, true, ctx.Err()
}

func (s *Service) runQueued(ctx context.Context, q RefreshQueue, interval time.Duration, onError func(jsonprofile.Collection, error)) error {
	cursor := ""
	nextAdopt := time.Time{}
	turns := 0
	report := func(c jsonprofile.Collection, err error) {
		if err != nil && !errors.Is(err, ErrPending) && onError != nil {
			onError(c, err)
		}
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(nextAdopt) {
			page, cancel := context.WithTimeout(ctx, 5*time.Second)
			next, err := q.AdoptRefresh(page, cursor, 16)
			cancel()
			if err == nil {
				cursor = next
			} else {
				report(jsonprofile.Collection{}, err)
			}
			nextAdopt = time.Now().Add(time.Second)
		}
		claim, cancel := context.WithTimeout(ctx, 5*time.Second)
		w, found, err := q.ClaimRefresh(claim, turns%16 == 15)
		cancel()
		report(w.Collection, err)
		if err == nil && found {
			turns++
			job, cancel := context.WithTimeout(ctx, s.workTimeout)
			open := func(ctx context.Context, c jsonprofile.Collection) (Snapshot, error) {
				if source, ok := s.source.(RefreshSource); ok {
					return source.OpenRefresh(ctx, w)
				}
				return s.source.Open(ctx, c)
			}
			g, unchanged, err := s.reuseAudit(job, w)
			if err == nil && !unchanged {
				g, err = s.refreshOpened(job, w.Collection, true, open)
			}
			cancel()
			if err == errRefreshSuperseded {
				continue // The source already released the obsolete claim.
			}
			complete := err == nil && g.Revision > 0 && g.Profile.Complete
			report(w.Collection, err)
			delay := interval
			if !complete && !errors.Is(err, ErrPending) {
				delay = time.Second
			}
			// Graceful shutdown releases (never acknowledges) the observed claim.
			// Crash/failed release leaves its finite lease for another worker.
			if ctx.Err() != nil {
				release, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = q.FinishRefresh(release, w, false, 0)
				cancel()
				return ctx.Err()
			}
			finish, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = q.FinishRefresh(finish, w, complete, delay)
			cancel()
			report(w.Collection, err)
			// A completed turn frees the worker for a different ready scope.
			// Partial or failed turns retain their backoff. Empty queues poll.
			if complete && err == nil {
				continue
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
