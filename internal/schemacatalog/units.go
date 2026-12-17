package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"

	"jsonstorage/internal/jsonprofile"
)

const UnitAlgorithm = "immutable-source-units-v1"
const UnitEvidenceSlice = UnitAlgorithm + ":" + jsonprofile.EvidenceVersion
const MaxSourceUnits = 4096

// A unit is an immutable disjoint live contribution. Version MUST include all
// applicable deletions, not merely a data object's content identity. MaxRecords
// is an upper bound (e.g. physical rows including tombstones), never a live count.
// MaxBytes is the immutable physical data-file size when known; zero means the
// adapter cannot provide it and consumers must retain their other fixed bounds.
type SourceUnit struct {
	ID, Version string
	MaxRecords  int64
	MaxBytes    int64
}
type UnitSnapshot interface {
	Snapshot
	Units(context.Context) ([]SourceUnit, bool, error) // false: use the exact fallback
	UnitPage(context.Context, SourceUnit, string, int) (RecordPage, error)
}
type UnitCheckpoint struct {
	Revision int64
	ID       string
	Source   jsonprofile.Source
	Cursor   string
	Evidence []byte
	Done     bool
}
type Units interface {
	LoadUnit(context.Context, jsonprofile.Collection, string) (UnitCheckpoint, error)
	SaveUnit(context.Context, int64, UnitCheckpoint) (UnitCheckpoint, error)
	PruneUnits(context.Context, Generation, []string) error
}

func validUnitID(id string) bool {
	b, e := hex.DecodeString(id)
	return e == nil && len(b) == 32 && hex.EncodeToString(b) == id
}
func UnitDigest(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }

func (s *Service) units(ctx context.Context, snap UnitSnapshot, repo Units, previous Generation) (Generation, bool, error) {
	units, supported, err := snap.Units(ctx)
	if err != nil || !supported {
		return Generation{}, supported, err
	}
	if len(units) > MaxSourceUnits {
		return Generation{}, true, jsonprofile.ErrIncomplete
	}
	source := jsonprofile.Source{Collection: snap.Identity().Collection, Slice: UnitEvidenceSlice, Snapshot: "empty"}
	p, err := jsonprofile.New(source, s.limits)
	if err != nil {
		return Generation{}, true, err
	}
	root, err := p.Evidence("")
	if err != nil {
		return Generation{}, true, err
	}
	used := 0
	ids := make([]string, 0, len(units))
	for _, unit := range units {
		if !validUnitID(unit.ID) || !validUnitID(unit.Version) || unit.MaxRecords < 0 || unit.MaxBytes < 0 || len(ids) > 0 && unit.ID <= ids[len(ids)-1] {
			return Generation{}, true, ErrNotReady
		}
		ids = append(ids, unit.ID)
		source.Snapshot = unit.Version
		state, e := repo.LoadUnit(ctx, source.Collection, unit.ID)
		if e != nil && !errors.Is(e, ErrNotFound) {
			return Generation{}, true, e
		}
		expected := state.Revision
		var evidence *jsonprofile.Evidence
		if state.Source == source {
			evidence, e = jsonprofile.DecodeEvidence(state.Evidence)
			if e != nil || !evidence.IsLeaf() || evidence.Partition() != "" || evidence.Summary().Source != source {
				return Generation{}, true, ErrNotReady
			}
			if !reflect.DeepEqual(evidence.Summary().Limits, s.limits) {
				evidence = nil
			}
		}
		if evidence == nil {
			state = UnitCheckpoint{ID: unit.ID, Source: source}
			p, e = jsonprofile.New(source, s.limits)
			if e != nil {
				return Generation{}, true, e
			}
			evidence, e = p.Evidence("")
			if e != nil {
				return Generation{}, true, e
			}
		}
		if !state.Done {
			if used == InferencePagesPerTurn {
				return Generation{}, true, ErrPending
			}
			if !inferencePageReady(ctx) {
				return Generation{}, true, inferencePageYield()
			}
			page, e := snap.UnitPage(ctx, unit, state.Cursor, InferencePageRecords)
			if e != nil {
				return Generation{}, true, e
			}
			if len(page.Records) > InferencePageRecords || len(page.Records) == 0 && !page.Done {
				return Generation{}, true, ErrNotReady
			}
			nextCursor := page.Cursor
			if nextCursor == "" && len(page.Records) > 0 {
				nextCursor = page.Records[len(page.Records)-1].ID
			}
			if len(nextCursor) > 4096 || !page.Done && (nextCursor == "" || nextCursor == state.Cursor) {
				return Generation{}, true, ErrNotReady
			}
			bytes := 0
			seen := map[string]bool{}
			for _, record := range page.Records {
				if !validInventoryID(source.Collection, record.ID) || seen[record.ID] ||
					(page.Cursor == "" && record.ID <= state.Cursor) || len(record.Raw) > InferencePageBytes-bytes || !record.validProfileInput(len(page.Records)) {
					return Generation{}, true, ErrNotReady
				}
				seen[record.ID] = true
				bytes += len(record.Raw)
			}
			state.Cursor = nextCursor
			pageEvidence, e := profilePage(ctx, source, s.limits, nil, "", true, page.Records)
			if e != nil {
				return Generation{}, true, e
			}
			evidence, e = jsonprofile.AppendLeafPage(evidence, pageEvidence)
			if e != nil {
				return Generation{}, true, e
			}
			if evidence.Summary().RecordsSeen > unit.MaxRecords {
				return Generation{}, true, ErrNotReady
			}
			if evidence.Summary().RecordsSeen > s.limits.Records {
				return Generation{}, true, jsonprofile.ErrIncomplete
			}
			state.Evidence, e = evidence.EncodePrivate()
			if e != nil {
				return Generation{}, true, e
			}
			state.Done = page.Done
			if _, e = repo.SaveUnit(ctx, expected, state); e != nil {
				return Generation{}, true, e
			}
			used++
			if !state.Done {
				return Generation{}, true, ErrPending
			}
		}
		if evidence.Summary().RecordsSeen > unit.MaxRecords {
			return Generation{}, true, ErrNotReady
		}
		mergeSource := source
		mergeSource.Snapshot = "union:" + fmt.Sprint(len(ids))
		root, err = jsonprofile.MergeLeafSources(mergeSource, "", []*jsonprofile.Evidence{root, evidence})
		if err != nil {
			return Generation{}, true, err
		}
		if root.Summary().RecordsSeen > s.limits.Records {
			return Generation{}, true, jsonprofile.ErrIncomplete
		}
	}
	profile := root.SummaryWithExamples()
	profile.Source = snap.Identity()
	g, err := s.publish(ctx, previous.Revision, profile, root.DiscoverySignatures())
	if err == nil {
		err = repo.PruneUnits(ctx, g, ids)
	}
	return g, true, err
}
