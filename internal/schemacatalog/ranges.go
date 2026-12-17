package schemacatalog

import (
	"context"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

// RangeUnitSlice versions the complete storage-adapter paging contract, not
// only jsonprofile's evidence encoding. V2 requires deterministic, gap-free
// paging of every immutable unit. Bumping this value deliberately invalidates
// V1 unit and aggregate checkpoints produced before physical Parquet pages were
// ordered by file_row_number.
const RangeUnitSlice = "field-range-units-v2:" + jsonprofile.EvidenceVersion
const RangeStepsPerTurn = 16

// RangeBuild binds unpublished metadata to one protected source and its ordered
// immutable-unit inventory. It is never query authority.
type RangeBuild struct {
	ID, Expected int64
	Source       jsonprofile.Source
	Limits       jsonprofile.Limits
	Inventory    string
	Units        int
}
type RangeWork struct {
	ID, Revision  int64
	Range         jsonprofile.FieldRange
	Unit          int
	Evidence      []byte                  // bounded aggregate for this range only
	Checkpoint    *jsonprofile.Checkpoint // optional process-local exact-byte binding
	Contributions *RangeContributions     `json:"-"`
}
type RangeUnit struct {
	Revision   int64
	Source     jsonprofile.Source
	Range      jsonprofile.FieldRange
	Cursor     string
	Digest     []byte `json:",omitempty"` // compatibility partition membership only
	Evidence   []byte
	Done       bool
	Checkpoint *jsonprofile.Checkpoint `json:"-"`
}

// RangeRepository stages bounded metadata, never an all-fields payload. Split
// preserves a complete disjoint field domain. Stage atomically writes a completed
// range's fields/signatures and advances coverage. Publish refuses pending work
// and switches the visible generation with expected-revision CAS.
type RangeRepository interface {
	BeginRanges(context.Context, int64, jsonprofile.Source, jsonprofile.Limits, string, int) (RangeBuild, error)
	NextRange(context.Context, RangeBuild) (RangeWork, bool, error)
	// SaveRange advances from the exact durable unit index, by at most
	// RangeStepsPerTurn groups of immutable units using the work revision as a CAS.
	SaveRange(context.Context, RangeBuild, int, RangeWork) error
	SplitRange(context.Context, RangeBuild, RangeWork, string) error
	StageRange(context.Context, RangeBuild, RangeWork) error
	PublishRanges(context.Context, RangeBuild) (Generation, error)
	LoadRangeUnit(context.Context, jsonprofile.Collection, string, jsonprofile.FieldRange) (RangeUnit, error)
	SaveRangeUnit(context.Context, string, int64, RangeUnit) error
}

// ExactPopulationSnapshot supplies an independent live-row count for the same
// protected cut. It is deliberately separate from the unit inventory: native
// file row counts are only upper bounds when position deletes exist.
type ExactPopulationSnapshot interface {
	ExactPopulation(context.Context) (int64, error)
}

// RangePopulationVerifier refuses publication when the staged schema population
// differs from the source engine's exact live-row count. This is a final fence,
// not a substitute for deterministic unit paging.
type RangePopulationVerifier interface {
	VerifyRangePopulation(context.Context, RangeBuild, int64) error
}

// EmptyRangeUnits is a compact negative-proof lookup. Implementations must not
// load nonempty whole-unit profiles just to check their record counts.
type EmptyRangeUnits interface {
	LoadEmptyRangeUnit(context.Context, jsonprofile.Collection, string) (RangeUnit, error)
}

func (s *Service) ranges(ctx context.Context, snap UnitSnapshot, repo RangeRepository, previous Generation) (Generation, bool, error) {
	timing := newRangeTimer(ctx)
	timing.bind(snap.Identity().Collection)
	defer timing.finish()
	timing.phase("inventory")
	inventory, supported, err := s.rangeInventory(ctx, snap, repo)
	if err != nil || !supported {
		return Generation{}, supported, err
	}
	contributions, err := pagedRangeContributions(ctx, inventory)
	if err != nil {
		return Generation{}, true, err
	}
	timing.phase("begin")
	b, err := repo.BeginRanges(ctx, previous.Revision, snap.Identity(), s.limits, contributions.Inventory(), inventory.Count())
	if err != nil {
		return Generation{}, true, err
	}
	pages := 0
	var rootCheckpoint *jsonprofile.Checkpoint // at most one range; no all-schema cache
	var working *RangeWork
	var durableUnit int
	flush := func() error {
		if working == nil || working.Unit == durableUnit {
			return nil
		}
		timing.phase("checkpoint_write")
		if err := repo.SaveRange(ctx, b, durableUnit, *working); err != nil {
			return err
		}
		working.Revision++
		durableUnit = working.Unit
		return nil
	}
	if timing != nil {
		timing.BuildID = b.ID
	}
	for step := 0; step < RangeStepsPerTurn; step++ {
		if err := ctx.Err(); err != nil {
			return Generation{}, true, err
		}
		var w RangeWork
		found := true
		if working != nil {
			w = *working
		} else {
			timing.phase("work_read")
			w, found, err = repo.NextRange(ctx, b)
			if err != nil {
				return Generation{}, true, err
			}
		}
		if !found {
			if population, ok := snap.(ExactPopulationSnapshot); ok {
				verifier, supported := repo.(RangePopulationVerifier)
				if !supported {
					return Generation{}, true, ErrNotReady
				}
				timing.phase("population")
				records, populationErr := population.ExactPopulation(ctx)
				if populationErr != nil {
					return Generation{}, true, populationErr
				}
				if records < 0 {
					return Generation{}, true, ErrNotReady
				}
				if populationErr = verifier.VerifyRangePopulation(ctx, b, records); populationErr != nil {
					return Generation{}, true, populationErr
				}
			}
			timing.phase("publish")
			g, err := repo.PublishRanges(ctx, b)
			return g, true, err
		}
		if w.Unit < 0 || w.Unit > inventory.Count() {
			return Generation{}, true, ErrNotReady
		}
		w.Contributions = contributions
		if reuse, ok := repo.(RangeReuse); ok && w.Unit == 0 && len(w.Evidence) == 0 && inventory.Count() > 0 {
			timing.phase("restore")
			var restored bool
			w, restored, err = reuse.RestoreRange(ctx, b, w)
			if err != nil {
				return Generation{}, true, err
			}
			if restored {
				rootCheckpoint = w.Checkpoint
				if timing != nil {
					timing.Restored++
					timing.ReusedUnits += w.Unit
				}
			}
		}
		if working == nil {
			working = &w
			durableUnit = w.Unit
		}
		timing.phase("decode")
		rootSource, err := RangeAggregateSource(b, w)
		if err != nil {
			return Generation{}, true, err
		}
		var root *jsonprofile.Evidence
		if len(w.Evidence) == 0 {
			if w.Unit != 0 {
				return Generation{}, true, ErrNotReady
			}
			p, e := jsonprofile.NewRange(rootSource, s.limits, w.Range)
			if e != nil {
				return Generation{}, true, e
			}
			root, err = p.Evidence("")
		} else {
			var matched bool
			if _, ok := w.Checkpoint.Match(w.Evidence); ok {
				rootCheckpoint = w.Checkpoint
			}
			root, matched = rootCheckpoint.Match(w.Evidence)
			if !matched {
				rootCheckpoint, err = jsonprofile.DecodeCheckpoint(w.Evidence)
				if err == nil {
					root, _ = rootCheckpoint.Match(w.Evidence)
				}
			}
		}
		if err != nil {
			return Generation{}, true, ErrNotReady
		}
		rootHeader := root.Header()
		if rootHeader.Source != rootSource || rootHeader.Limits != s.limits || rootHeader.Range == nil || *rootHeader.Range != w.Range {
			return Generation{}, true, ErrNotReady
		}
		if w.Unit == inventory.Count() {
			if err = flush(); err != nil {
				return Generation{}, true, err
			}
			w = *working
			if len(w.Evidence) == 0 {
				rootCheckpoint, err = root.Checkpoint()
				if err == nil {
					w.Evidence = rootCheckpoint.Bytes()
				}
			}
			w.Checkpoint = rootCheckpoint
			if err == nil {
				timing.phase("stage")
				err = repo.StageRange(ctx, b, w)
			}
			if err != nil {
				return Generation{}, true, err
			}
			if timing != nil {
				timing.Staged++
			}
			working = nil
			continue
		}
		group, err := readRangeGroup(ctx, inventory, w.Unit)
		if err != nil {
			return Generation{}, true, err
		}
		evidence, err := s.profileRangeGroup(ctx, snap, repo, b.Source.Collection, w.Range, group, &pages, timing)
		if err != nil {
			var overflow *jsonprofile.RangeOverflow
			if errors.As(err, &overflow) && overflow.SplitAt != "" {
				timing.phase("split")
				if err = repo.SplitRange(ctx, b, w, overflow.SplitAt); err != nil {
					return Generation{}, true, err
				}
				if timing != nil {
					timing.Split++
				}
				working = nil
				continue
			}
			if flushErr := flush(); flushErr != nil {
				return Generation{}, true, flushErr
			}
			return Generation{}, true, err
		}
		next := w
		next.Unit += len(group)
		rootSource, err = RangeAggregateSource(b, next)
		if err != nil {
			return Generation{}, true, err
		}
		timing.phase("merge")
		root, err = jsonprofile.MergeLeafSources(rootSource, "", []*jsonprofile.Evidence{root, evidence})
		if err != nil {
			var overflow *jsonprofile.RangeOverflow
			if errors.As(err, &overflow) && overflow.SplitAt != "" {
				timing.phase("split")
				if err = repo.SplitRange(ctx, b, w, overflow.SplitAt); err != nil {
					return Generation{}, true, err
				}
				if timing != nil {
					timing.Split++
				}
				working = nil
				continue
			}
			return Generation{}, true, err
		}
		w.Unit = next.Unit
		timing.phase("encode")
		rootCheckpoint, err = root.Checkpoint()
		if err == nil {
			w.Evidence = rootCheckpoint.Bytes()
			w.Checkpoint = rootCheckpoint
		}
		if err != nil {
			return Generation{}, true, err
		}
		working = &w
		if timing != nil {
			timing.Merged++
		}
	}
	if err = flush(); err != nil {
		return Generation{}, true, err
	}
	return Generation{}, true, ErrPending
}

func completeEmptyRangeUnit(state RangeUnit, source jsonprofile.Source, limits jsonprofile.Limits) (bool, error) {
	if !state.Done || state.Source != source || state.Range != (jsonprofile.FieldRange{}) {
		return false, nil
	}
	e, err := jsonprofile.DecodeEvidence(state.Evidence)
	if err != nil {
		return false, ErrNotReady
	}
	p := e.Summary()
	if !e.IsLeaf() || e.Partition() != "" || p.Source != source || p.Range == nil || *p.Range != state.Range || !p.Complete || p.RecordsSeen != p.RecordsProfiled {
		return false, ErrNotReady
	}
	return p.Limits == limits && p.RecordsSeen == 0 && len(p.Fields) == 0, nil
}

func (s *Service) saveEmptyRangeUnit(ctx context.Context, repo RangeRepository, unit SourceUnit, source jsonprofile.Source) error {
	state, err := repo.LoadRangeUnit(ctx, source.Collection, unit.ID, jsonprofile.FieldRange{})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	empty, err := completeEmptyRangeUnit(state, source, s.limits)
	if err != nil || empty {
		return err
	}
	p, err := jsonprofile.NewRange(source, s.limits, jsonprofile.FieldRange{})
	if err != nil {
		return err
	}
	e, err := p.Evidence("")
	if err != nil {
		return err
	}
	wire, err := e.EncodePrivate()
	if err != nil {
		return err
	}
	return repo.SaveRangeUnit(ctx, unit.ID, state.Revision, RangeUnit{Source: source, Done: true, Evidence: wire})
}

func (s *Service) profileRangeUnit(ctx context.Context, snap UnitSnapshot, repo RangeRepository, collection jsonprofile.Collection, part jsonprofile.FieldRange, u SourceUnit, pages *int, timing *rangeTimer) (*jsonprofile.Evidence, error) {
	source := jsonprofile.Source{Collection: collection, Slice: RangeUnitSlice, Snapshot: u.Version}
	timing.phase("unit_read")
	state, err := repo.LoadRangeUnit(ctx, collection, u.ID, part)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	expected := state.Revision
	timing.phase("decode")
	var evidence *jsonprofile.Evidence
	if state.Source == source {
		var matched bool
		evidence, matched = state.Checkpoint.Match(state.Evidence)
		if !matched {
			evidence, err = jsonprofile.DecodeEvidence(state.Evidence)
		}
		if err != nil {
			return nil, ErrNotReady
		}
		header := evidence.Header()
		if !evidence.IsLeaf() || evidence.Partition() != "" || header.Source != source || header.Range == nil || *header.Range != part {
			return nil, ErrNotReady
		}
		if header.Limits != s.limits {
			evidence = nil
		}
	}
	if evidence == nil {
		state = RangeUnit{Source: source, Range: part}
		p, e := jsonprofile.NewRange(source, s.limits, part)
		if e != nil {
			return nil, e
		}
		evidence, err = p.Evidence("")
		if err != nil {
			return nil, err
		}
	}
	if _, err = partitionRangeDigest(snap, u, state, evidence.Header().RecordsSeen, nil); err != nil {
		return nil, err
	}
	for !state.Done {
		if *pages == InferencePagesPerTurn {
			return nil, ErrPending
		}
		if !inferencePageReady(ctx) {
			return nil, inferencePageYield()
		}
		timing.phase("raw_read")
		limit := int(min(int64(InferencePageRecords), s.limits.Records))
		page, e := snap.UnitPage(ctx, u, state.Cursor, limit)
		if e != nil {
			return nil, e
		}
		(*pages)++
		if len(page.Records) > limit || len(page.Records) == 0 && !page.Done {
			return nil, ErrNotReady
		}
		nextCursor := page.Cursor
		if nextCursor == "" && len(page.Records) > 0 {
			nextCursor = page.Records[len(page.Records)-1].ID
		}
		if len(nextCursor) > 4096 || !page.Done && (nextCursor == "" || nextCursor == state.Cursor) {
			return nil, ErrNotReady
		}
		state.Digest, err = partitionRangeDigest(snap, u, state, evidence.Header().RecordsSeen, &page)
		if err != nil {
			return nil, err
		}
		timing.phase("profile")
		size := 0
		seen := map[string]bool{}
		for _, record := range page.Records {
			if !validInventoryID(source.Collection, record.ID) || seen[record.ID] ||
				(page.Cursor == "" && record.ID <= state.Cursor) || len(record.Raw) > InferencePageBytes-size || !record.validProfileInput(len(page.Records)) {
				return nil, ErrNotReady
			}
			seen[record.ID] = true
			size += len(record.Raw)
		}
		state.Cursor = nextCursor
		pe, e := profilePage(ctx, source, s.limits, &part, "", false, page.Records)
		if e == nil {
			evidence, e = jsonprofile.AppendLeafPage(evidence, pe)
		}
		if e != nil {
			return nil, e
		}
		if evidence.Header().RecordsSeen > u.MaxRecords {
			return nil, ErrNotReady
		}
		state.Done = page.Done
		timing.phase("encode")
		state.Checkpoint, err = evidence.Checkpoint()
		if err == nil {
			state.Evidence = state.Checkpoint.Bytes()
		}
		if err == nil {
			timing.phase("checkpoint_write")
			err = repo.SaveRangeUnit(ctx, u.ID, expected, state)
		}
		if err != nil {
			return nil, err
		}
		expected++
	}
	unitHeader := evidence.Header()
	if !unitHeader.Complete || unitHeader.RecordsSeen > u.MaxRecords {
		return nil, ErrNotReady
	}
	if unitHeader.RecordsSeen == 0 && part != (jsonprofile.FieldRange{}) {
		timing.phase("empty_proofs")
		if err = s.saveEmptyRangeUnit(ctx, repo, u, source); err != nil {
			return nil, err
		}
	}
	return evidence, nil
}
