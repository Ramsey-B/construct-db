package schemacatalog

import (
	"context"
	"errors"
	"math"
	"strconv"

	"jsonstorage/internal/jsonprofile"
)

const RangeGroupUnits = 16
const rangeGroupAlgorithm = "range-group-v2:" + RangeUnitSlice

// Boundaries are anchored to hashes of unit IDs so an insertion can shift nearby groups
// without invalidating every group after it. The hard cap bounds cold work
// even when an unusually long run has no anchor. Hashing the whole ID also
// covers physical range IDs with aligned row offsets.
func readRangeGroup(ctx context.Context, inventory UnitInventory, start int) ([]SourceUnit, error) {
	if start < 0 || start >= inventory.Count() {
		return nil, ErrNotReady
	}
	prefix, err := inventory.Prefix(ctx, start)
	if err != nil {
		return nil, err
	}
	var group []SourceUnit
	previousID := ""
	end := start + min(RangeGroupUnits, inventory.Count()-start)
	for i := start; i < end; i++ {
		u, err := inventory.Unit(ctx, i)
		if err != nil {
			return nil, err
		}
		next, err := ExtendUnitPrefix(prefix, previousID, u)
		if err != nil {
			return nil, err
		}
		if i > start && UnitDigest(u.ID)[0] == '0' {
			break
		}
		group = append(group, u)
		prefix, previousID = next, u.ID
	}
	expected, err := inventory.Prefix(ctx, start+len(group))
	if err != nil {
		return nil, err
	}
	if prefix != expected {
		return nil, ErrNotReady
	}
	return group, nil
}

// Store the group's reduction in the same private, scoped checkpoint store
// as leaf evidence. Group membership and every delete-sensitive version are
// bound independently of their positions in the collection inventory.
func (s *Service) profileRangeGroup(ctx context.Context, snap UnitSnapshot, repo RangeRepository, collection jsonprofile.Collection, part jsonprofile.FieldRange, group []SourceUnit, pages *int, timing *rangeTimer) (*jsonprofile.Evidence, error) {
	if len(group) == 1 {
		return s.profileRangeUnit(ctx, snap, repo, collection, part, group[0], pages, timing)
	}
	id := UnitDigest(rangeGroupAlgorithm + ":" + group[0].ID)
	binding := UnitDigest(rangeGroupAlgorithm)
	maxRecords := make([]int64, len(group)+1)
	for i, unit := range group {
		var err error
		binding, err = ExtendUnitPrefix(binding, "", unit)
		if err != nil || unit.MaxRecords > math.MaxInt64-maxRecords[i] {
			return nil, ErrNotReady
		}
		maxRecords[i+1] = maxRecords[i] + unit.MaxRecords
	}
	source := func(n int) jsonprofile.Source {
		return jsonprofile.Source{Collection: collection, Slice: RangeUnitSlice, Snapshot: "group:" + binding + ":" + strconv.Itoa(n)}
	}

	timing.phase("group_read")
	state, err := repo.LoadRangeUnit(ctx, collection, id, part)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	expected := state.Revision
	var root *jsonprofile.Evidence
	var from int
	timing.phase("decode")
	offset, err := strconv.Atoi(state.Cursor)
	if err == nil && offset > 0 && offset <= len(group) && state.Source == source(offset) {
		if state.Done != (offset == len(group)) {
			return nil, ErrNotReady
		}
		var matched bool
		root, matched = state.Checkpoint.Match(state.Evidence)
		if !matched {
			root, err = jsonprofile.DecodeEvidence(state.Evidence)
			if err != nil {
				return nil, ErrNotReady
			}
		}
		h := root.Header()
		if !root.IsLeaf() || root.Partition() != "" || !h.Complete || h.Source != state.Source ||
			h.Range == nil || *h.Range != part || h.RecordsSeen != h.RecordsProfiled || h.RecordsSeen > maxRecords[offset] {
			return nil, ErrNotReady
		}
		if h.Limits == s.limits {
			from = offset
			if state.Done {
				if timing != nil {
					timing.ReusedGroups++
					timing.ReusedUnits += offset
				}
				return root, nil
			}
		} else {
			root = nil
		}
	}

	i := from
	var pending error
	for ; i < len(group); i++ {
		leaf, err := s.profileRangeUnit(ctx, snap, repo, collection, part, group[i], pages, timing)
		if err != nil {
			if !errors.Is(err, ErrPending) {
				return nil, err
			}
			pending = err
			break
		}
		timing.phase("group_merge")
		inputs := []*jsonprofile.Evidence{leaf}
		if root != nil {
			inputs = []*jsonprofile.Evidence{root, leaf}
		}
		root, err = jsonprofile.MergeLeafSources(source(i+1), "", inputs)
		if err != nil {
			return nil, err
		}
	}
	if i > from {
		timing.phase("encode")
		checkpoint, err := root.Checkpoint()
		if err != nil {
			return nil, err
		}
		timing.phase("checkpoint_write")
		state = RangeUnit{Source: source(i), Range: part, Cursor: strconv.Itoa(i), Evidence: checkpoint.Bytes(), Done: i == len(group), Checkpoint: checkpoint}
		if err := repo.SaveRangeUnit(ctx, id, expected, state); err != nil {
			return nil, err
		}
	}
	if i < len(group) {
		return nil, pending
	}
	return root, nil
}
