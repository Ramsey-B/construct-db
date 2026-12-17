package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"sort"
	"unicode/utf8"
)

const partitionRangeAlgorithm = "partition-field-ranges-v1"

// Adapt an already complete inventory, not raw-file guesses. The domain worker
// verifies each partition's exact record-token stream for every field interval.
type partitionRangeSnapshot struct {
	PartitionSnapshot
	units []SourceUnit
	parts map[string]Partition
}

func newPartitionRangeSnapshot(snap PartitionSnapshot, parts []Partition) (*partitionRangeSnapshot, error) {
	if len(parts) != 16 {
		return nil, ErrNotReady
	}
	s := &partitionRangeSnapshot{PartitionSnapshot: snap, parts: make(map[string]Partition, 16)}
	for i, p := range parts {
		if p.Prefix != string("0123456789abcdef"[i]) || p.Records < 0 || !validUnitID(p.Version) {
			return nil, ErrNotReady
		}
		wire, _ := json.Marshal([]any{partitionRangeAlgorithm, p.Prefix, p.Version, p.Records})
		u := SourceUnit{ID: UnitDigest(partitionRangeAlgorithm + ":" + p.Prefix), Version: UnitDigest(string(wire)), MaxRecords: p.Records}
		s.units = append(s.units, u)
		s.parts[u.ID] = p
	}
	sort.Slice(s.units, func(i, j int) bool { return s.units[i].ID < s.units[j].ID })
	return s, nil
}

func (s *partitionRangeSnapshot) Units(context.Context) ([]SourceUnit, bool, error) {
	return append([]SourceUnit(nil), s.units...), true, nil
}
func (s *partitionRangeSnapshot) partition(u SourceUnit) (Partition, error) {
	for _, expected := range s.units {
		if expected == u {
			return s.parts[u.ID], nil
		}
	}
	return Partition{}, ErrNotReady
}
func (s *partitionRangeSnapshot) UnitPage(ctx context.Context, u SourceUnit, after string, limit int) (RecordPage, error) {
	p, err := s.partition(u)
	if err != nil {
		return RecordPage{}, err
	}
	return s.Page(ctx, p, after, limit)
}

// A nil page checks saved progress, including completed cached units. A nonnil
// page advances its digest, which is saved atomically with the evidence/cursor.
// Native file units use their existing source/coverage contract unchanged.
func partitionRangeDigest(snap UnitSnapshot, u SourceUnit, state RangeUnit, records int64, page *RecordPage) ([]byte, error) {
	s, ok := snap.(*partitionRangeSnapshot)
	if !ok {
		return state.Digest, nil
	}
	p, err := s.partition(u)
	if err != nil || records < 0 || records > p.Records {
		return nil, ErrNotReady
	}
	h := sha256.New()
	if len(state.Digest) > 0 {
		if len(state.Digest) > 256 || h.(encoding.BinaryUnmarshaler).UnmarshalBinary(state.Digest) != nil {
			return nil, ErrNotReady
		}
	} else if records != 0 || state.Cursor != "" {
		return nil, ErrNotReady
	}
	if records == 0 && state.Cursor != "" || records > 0 && (!validInventoryID(s.Identity().Collection, state.Cursor) || RecordPartition(state.Cursor) != p.Prefix) {
		return nil, ErrNotReady
	}
	done := state.Done
	if page != nil {
		if done {
			return nil, ErrNotReady
		}
		previous := state.Cursor
		for _, r := range page.Records {
			if !validInventoryID(s.Identity().Collection, r.ID) || r.ID <= previous || RecordPartition(r.ID) != p.Prefix || r.Version == "" || len(r.Version) > 256 || !utf8.ValidString(r.Version) {
				return nil, ErrNotReady
			}
			if records == p.Records {
				return nil, ErrNotReady
			}
			WriteRecordToken(h, r.ID, r.Version)
			previous = r.ID
			records++
		}
		done = page.Done
	}
	if done && (records != p.Records || hex.EncodeToString(h.Sum(nil)) != p.Version) {
		return nil, ErrNotReady
	}
	return h.(encoding.BinaryMarshaler).MarshalBinary()
}
