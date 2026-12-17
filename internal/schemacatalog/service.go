// Package schemacatalog maintains current JSON schemas independently of storage
// engines. A generation describes one immutable live-record cut, not history.
package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"jsonstorage/internal/jsonprofile"
)

var (
	ErrNotFound      = errors.New("schema not found")
	ErrConflict      = errors.New("schema generation changed")
	ErrNotReady      = errors.New("schema does not completely describe requested source")
	ErrField         = errors.New("schema field unavailable or unsupported")
	ErrPagedRequired = errors.New("whole-profile read exceeds budget; use indexed field pages")
)

// Snapshot implementations must visit each live record exactly once, excluding
// tombstones. Walk returns false when its record budget prevents exhaustion.
// The cut must remain immutable and protected through Close, including on errors.
type Snapshot interface {
	Identity() jsonprofile.Source
	Walk(context.Context, int64, func([]byte) error) (exhausted bool, err error)
	Close() error
}

type Source interface {
	Open(context.Context, jsonprofile.Collection) (Snapshot, error)
	// Discover is a bounded, stable keyset page of durably enrolled collections.
	// An empty next cursor ends a sweep. New enrollment is caught next sweep.
	Discover(context.Context, string, int) ([]jsonprofile.Collection, string, error)
}

type Generation struct {
	Revision int64               `json:"generation"`
	Profile  jsonprofile.Summary `json:"profile"`
}

// Repository is trusted server metadata, not model/caller-supplied authority.
// Replace atomically publishes expected+1 or returns ErrConflict. A failed
// publication must never expose a mixture of fields from two generations.
type Repository interface {
	Load(context.Context, jsonprofile.Collection) (Generation, error)
	Replace(context.Context, int64, jsonprofile.Summary) (Generation, error)
}

type Service struct {
	source      Source
	repo        Repository
	limits      jsonprofile.Limits
	workTimeout time.Duration
}

const defaultWorkTimeout = 45 * time.Second

func New(source Source, repo Repository, limits jsonprofile.Limits) (*Service, error) {
	if source == nil || repo == nil {
		return nil, errors.New("schema dependencies required")
	}
	_, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "check", CollectionID: "check"}, Slice: "current", Snapshot: "check"}, limits)
	if err != nil {
		return nil, err
	}
	return &Service{source: source, repo: repo, limits: limits, workTimeout: defaultWorkTimeout}, nil
}

// WithWorkTimeout returns an independent service with a bounded queued-turn
// deadline. Large bucket-backed collections can checkpoint ordinary range work,
// but their final exact population aggregate is intentionally not checkpointed;
// deployments must be able to give that correctness fence enough finite time.
func (s *Service) WithWorkTimeout(timeout time.Duration) (*Service, error) {
	if s == nil || timeout < 30*time.Second || timeout > 10*time.Minute {
		return nil, errors.New("schema work timeout must be between 30s and 10m")
	}
	copy := *s
	copy.workTimeout = timeout
	return &copy, nil
}

// Refresh advances checkpointed field ranges or partitions when supported;
// ErrPending asks the worker for another bounded turn without publishing partial
// authority. Other adapters retain the bounded full-rebuild path. Neither path
// subtracts from non-subtractable sketches. Identical source+limits reuse the
// published generation without rescanning source data.
// The returned generation may contain only its header; use Reader for fields.
func (s *Service) Refresh(ctx context.Context, c jsonprofile.Collection) (g Generation, err error) {
	return s.refresh(ctx, c, false)
}

// A queued claim advances bounded checkpoints on its protected cut until it
// finishes, reaches its deadline, or explicitly yields to a newer publication.
func (s *Service) refresh(ctx context.Context, c jsonprofile.Collection, finishClaim bool) (g Generation, err error) {
	return s.refreshOpened(ctx, c, finishClaim, s.source.Open)
}

func (s *Service) refreshOpened(ctx context.Context, c jsonprofile.Collection, finishClaim bool, open func(context.Context, jsonprofile.Collection) (Snapshot, error)) (g Generation, err error) {
	// Parent refresh spans include nested range timings; observers must not sum
	// both as independent work. Scope is a bounded hash, never record content.
	timing := newRangeTimer(ctx)
	timing.bind(c)
	defer timing.finish()
	timing.phase("refresh_header")
	if finishClaim {
		if _, bounded := ctx.Deadline(); !bounded {
			return g, errors.New("schema refresh claim requires a deadline")
		}
	}
	if err = c.Validate(); err != nil {
		return g, err
	}
	var previous Generation
	if reader, ok := s.repo.(Reader); ok {
		previous, err = reader.Header(ctx, c)
		if errors.Is(err, ErrNotReady) {
			previous, err = s.repo.Load(ctx, c)
		} // bounded legacy backfill
	} else {
		previous, err = s.repo.Load(ctx, c)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return g, err
	}
	timing.phase("refresh_capture")
	snap, err := open(ctx, c)
	if err != nil {
		return g, err
	}
	defer func() {
		timing.phase("refresh_close")
		if closeErr := snap.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		if err != nil {
			g = Generation{}
		}
	}()
	timing.phase("refresh_inference")
	for {
		if err = ctx.Err(); err != nil {
			return g, err
		}
		g, err = s.refreshSnapshot(ctx, c, snap, previous)
		if !finishClaim || !errors.Is(err, ErrPending) || errors.Is(err, errInferencePageBudget) {
			return g, err
		}
		if checkpoint, ok := snap.(RefreshCheckpointSnapshot); ok {
			yielded, e := checkpoint.SupersedeRefresh(ctx)
			if e != nil {
				return Generation{}, e
			}
			if yielded {
				return Generation{}, errRefreshSuperseded
			}
		}
	}
}

func (s *Service) refreshSnapshot(ctx context.Context, c jsonprofile.Collection, snap Snapshot, previous Generation) (g Generation, err error) {
	id := snap.Identity()
	rangeAttempt := false
	_, rangeCapable := s.repo.(RangeRepository)
	if id.Collection != c {
		return g, ErrNotReady
	}
	upgrade := rangeCapable && needsFieldRangeUpgrade(previous.Profile)
	if rangeCapable && needsPopulationUpgrade(previous.Profile) {
		_, native := snap.(PagedUnitSnapshot)
		_, paged := snap.(InventorySnapshot)
		_, durable := s.repo.(Inventories)
		upgrade = upgrade || native || paged && durable
	}
	if previous.Revision > 0 && !upgrade && previous.Profile.Source == id && previous.Profile.Version == jsonprofile.Version && reflect.DeepEqual(previous.Profile.Limits, s.limits) {
		ready := true
		if repo, ok := s.repo.(DiscoveryPublisher); ok {
			ready, err = repo.DiscoveryReady(ctx, c, previous.Revision)
			if err != nil {
				return g, err
			}
		}
		if ready {
			return previous, nil
		}
	}
	if native, ok := snap.(UnitSnapshot); ok {
		if ranges, ok := s.repo.(RangeRepository); ok {
			var supported bool
			g, supported, err = s.ranges(ctx, native, ranges, previous)
			rangeAttempt = supported
			if supported && !errors.Is(err, jsonprofile.ErrIncomplete) || err != nil && !errors.Is(err, jsonprofile.ErrIncomplete) {
				return g, err
			}
			if errors.Is(err, jsonprofile.ErrIncomplete) {
				goto fullProfile
			}
		} else if units, ok := s.repo.(Units); ok {
			var supported bool
			g, supported, err = s.units(ctx, native, units, previous)
			if err != nil && !errors.Is(err, jsonprofile.ErrIncomplete) || supported && err == nil {
				return g, err
			}
			if errors.Is(err, jsonprofile.ErrIncomplete) {
				goto fullProfile
			}
		}
	}
	if partitioned, ok := snap.(PartitionSnapshot); ok {
		if ranges, ok := s.repo.(RangeRepository); ok {
			rangeAttempt = true
			parts, complete, e := s.inventory(ctx, partitioned)
			if errors.Is(e, jsonprofile.ErrIncomplete) || e == nil && !complete {
				goto fullProfile
			}
			if e != nil {
				return g, e
			}
			adapted, e := newPartitionRangeSnapshot(partitioned, parts)
			if e != nil {
				return g, e
			}
			g, _, err = s.ranges(ctx, adapted, ranges, previous)
			if !errors.Is(err, jsonprofile.ErrIncomplete) {
				return g, err
			}
			goto fullProfile
		}
		if checkpoints, ok := s.repo.(Checkpoints); ok {
			g, err = s.incremental(ctx, partitioned, checkpoints, previous)
			if !errors.Is(err, jsonprofile.ErrIncomplete) {
				return g, err
			}
			// Explicitly publish incomplete evidence under existing budgets; never
			// treat an incomplete inventory/union as a complete collection.
		}
	}
fullProfile:
	p, err := jsonprofile.New(id, s.limits)
	if err != nil {
		return g, err
	}
	exhausted, err := snap.Walk(ctx, s.limits.Records, func(raw []byte) error {
		err := p.Observe(raw)
		if errors.Is(err, jsonprofile.ErrIncomplete) {
			return nil
		}
		return err
	})
	if err != nil {
		return g, err
	}
	profile := p.SummaryWithExamples()
	if rangeAttempt && !profile.Complete {
		// Avoid rebuilding unchanged invalid input forever. Legacy width failures
		// get one range-aware rebuild; changed source/limits still invalidate reuse.
		profile.Reasons = append(profile.Reasons, "field_range_incomplete")
	}
	if !exhausted {
		profile.Complete = false
		profile.Reasons = append(profile.Reasons, "source_record_budget")
	}
	if rangeAttempt && !profile.Complete {
		profile.Reasons = append(profile.Reasons, "population_stream_incomplete")
	}
	return s.publish(ctx, previous.Revision, profile, p.DiscoverySignatures())
}

func needsPopulationUpgrade(p jsonprofile.Summary) bool {
	if p.Complete {
		return false
	}
	population := false
	for _, reason := range p.Reasons {
		if reason == "population_stream_incomplete" {
			return false
		}
		if reason == "source_record_budget" || reason == "record_count_budget" {
			population = true
		}
	}
	return population
}

func needsFieldRangeUpgrade(p jsonprofile.Summary) bool {
	width := false
	for _, reason := range p.Reasons {
		if reason == "field_range_incomplete" {
			return false
		}
		switch reason {
		case "record_field_budget", "collection_field_budget", "record_metadata_budget", "collection_metadata_budget":
			width = true
		}
	}
	return !p.Complete && width
}

// Run consumes durable changed work when the source supports RefreshQueue, with
// bounded adoption and audits for recovery. Other sources retain enrollment scans.
// Work leases are scheduling only; publication races remain fenced by repository CAS.
func (s *Service) Run(ctx context.Context, interval time.Duration, onError func(jsonprofile.Collection, error)) error {
	if interval <= 0 {
		return errors.New("positive schema poll interval required")
	}
	if queue, ok := s.source.(RefreshQueue); ok {
		return s.runQueued(ctx, queue, interval, onError)
	}
	cursor := ""
	for {
		collections, next, err := s.source.Discover(ctx, cursor, 16)
		if err != nil {
			if onError != nil {
				onError(jsonprofile.Collection{}, err)
			}
		} else {
			for _, c := range collections {
				job, cancel := context.WithTimeout(ctx, s.workTimeout)
				_, err := s.Refresh(job, c)
				cancel()
				if err != nil && !errors.Is(err, ErrPending) && onError != nil {
					onError(c, err)
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
			cursor = next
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

func (g Generation) Require(source jsonprofile.Source) error {
	if g.Revision < 1 || g.Profile.Version != jsonprofile.Version || g.Profile.Range != nil || g.Profile.Source != source || !g.Profile.Complete || len(g.Profile.Reasons) != 0 || g.Profile.RecordsSeen != g.Profile.RecordsProfiled {
		return ErrNotReady
	}
	return nil
}

// FieldPage is tied to a generation; clients must restart navigation after drift.
// It deliberately exposes no private overlap hashes or record samples.
func (g Generation) FieldPage(revision int64, after string, limit int) ([]jsonprofile.Field, error) {
	if revision != g.Revision {
		return nil, ErrConflict
	}
	if g.Profile.Version != jsonprofile.Version {
		return nil, ErrNotReady
	}
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("field page limit outside 1..100")
	}
	fields := make([]jsonprofile.Field, 0, limit)
	for _, f := range g.Profile.Fields {
		if f.Path > after {
			fields = append(fields, f)
			if len(fields) == limit {
				break
			}
		}
	}
	return fields, nil
}
