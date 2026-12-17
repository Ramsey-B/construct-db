package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"errors"
	"hash"
	"math"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// Metadata pages are larger than raw JSON pages to avoid a tiny-query-per-128-ID
// discovery loop. Both count and bytes are bounded independently.
const InventoryPageRecords = 4096
const InventoryPageBytes = 1 << 20

// v2 removes the whole-population budget. Old checkpoints restart with CAS;
// only complete ordered traversal, never reaching a count threshold, proves EOF.
const InventoryAlgorithm = PartitionAlgorithm + ":inventory-stream-v2"

// InventoryRecord contains no raw JSON or sampled field values.
type InventoryRecord struct{ ID, Version string }
type InventoryPage struct {
	Records []InventoryRecord
	Done    bool
}

// InventorySnapshot pages the entire live population of the immutable Identity,
// in strictly increasing record-ID order. Done proves exhaustion, not truncation.
// The adapter must apply all deletes at that cut, exactly as for raw Page reads.
type InventorySnapshot interface {
	Snapshot
	InventoryPage(context.Context, string, int) (InventoryPage, error)
}

type InventoryPartition struct {
	Records int64
	Digest  []byte // private incremental SHA256 state, not model metadata
}
type InventoryCheckpoint struct {
	Revision   int64
	Source     jsonprofile.Source
	Algorithm  string
	Cursor     string
	Records    int64
	Done       bool
	Partitions []InventoryPartition
}
type Inventories interface {
	LoadInventory(context.Context, jsonprofile.Collection) (InventoryCheckpoint, error)
	SaveInventory(context.Context, int64, InventoryCheckpoint) (InventoryCheckpoint, error)
}

func (s InventoryCheckpoint) Validate() error {
	if s.Source.Collection.Validate() != nil || s.Source.Slice == "" || s.Source.Snapshot == "" ||
		len(s.Source.Slice) > 4096 || len(s.Source.Snapshot) > 4096 || s.Algorithm != InventoryAlgorithm ||
		s.Records < 0 || len(s.Partitions) != 16 {
		return ErrNotReady
	}
	if s.Records == 0 && s.Cursor != "" || s.Records > 0 && !validInventoryID(s.Source.Collection, s.Cursor) {
		return ErrNotReady
	}
	var total int64
	for _, p := range s.Partitions {
		if p.Records < 0 || p.Records > s.Records-total || len(p.Digest) > 256 {
			return ErrNotReady
		}
		h := sha256.New()
		if h.(encoding.BinaryUnmarshaler).UnmarshalBinary(p.Digest) != nil {
			return ErrNotReady
		}
		total += p.Records
	}
	if total != s.Records {
		return ErrNotReady
	}
	return nil
}

func validInventoryID(c jsonprofile.Collection, id string) bool {
	_, err := (jsonprofile.RecordKey{Collection: c, RecordID: id}).Encoding()
	return err == nil
}

func newInventory(source jsonprofile.Source) InventoryCheckpoint {
	c := InventoryCheckpoint{Source: source, Algorithm: InventoryAlgorithm}
	for i := 0; i < 16; i++ {
		d, _ := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
		c.Partitions = append(c.Partitions, InventoryPartition{Digest: d})
	}
	return c
}

func advanceInventory(ctx context.Context, snap InventorySnapshot, state InventoryCheckpoint) (InventoryCheckpoint, error) {
	if err := state.Validate(); err != nil || state.Source != snap.Identity() || state.Done {
		return InventoryCheckpoint{}, ErrNotReady
	}
	limit := InventoryPageRecords
	page, err := snap.InventoryPage(ctx, state.Cursor, limit)
	if err != nil {
		return InventoryCheckpoint{}, err
	}
	if len(page.Records) > limit || len(page.Records) == 0 && !page.Done {
		return InventoryCheckpoint{}, ErrNotReady
	}
	// Population is not a scheduling limit. Refuse integer overflow rather than
	// wrap coverage counters or claim an exhausted prefix is a complete source.
	if int64(len(page.Records)) > math.MaxInt64-state.Records {
		return InventoryCheckpoint{}, ErrNotReady
	}
	digests := make([]hash.Hash, 16)
	// Copy before mutation: callers/repositories may retain the old checkpoint.
	state.Partitions = append([]InventoryPartition(nil), state.Partitions...)
	for i, p := range state.Partitions {
		digests[i] = sha256.New()
		_ = digests[i].(encoding.BinaryUnmarshaler).UnmarshalBinary(p.Digest) // validated above
	}
	bytes := 0
	for _, record := range page.Records {
		bytes += len(record.ID) + len(record.Version)
		if bytes > InventoryPageBytes {
			return InventoryCheckpoint{}, ErrNotReady
		}
		if !validInventoryID(state.Source.Collection, record.ID) || record.ID <= state.Cursor ||
			record.Version == "" || len(record.Version) > 256 || !utf8.ValidString(record.Version) {
			return InventoryCheckpoint{}, ErrNotReady
		}
		i := strings.IndexByte("0123456789abcdef", RecordPartition(record.ID)[0])
		WriteRecordToken(digests[i], record.ID, record.Version)
		state.Partitions[i].Records++
		state.Records++
		state.Cursor = record.ID
	}
	for i, h := range digests {
		state.Partitions[i].Digest, _ = h.(encoding.BinaryMarshaler).MarshalBinary()
	}
	state.Done = page.Done
	return state, nil
}

func inventoryParts(state InventoryCheckpoint) []Partition {
	parts := make([]Partition, 16)
	for i, p := range state.Partitions {
		h := sha256.New()
		_ = h.(encoding.BinaryUnmarshaler).UnmarshalBinary(p.Digest)
		parts[i] = Partition{Prefix: string("0123456789abcdef"[i]), Records: p.Records, Version: hex.EncodeToString(h.Sum(nil))}
	}
	return parts
}

func (s *Service) inventory(ctx context.Context, snap PartitionSnapshot) ([]Partition, bool, error) {
	paged, ok := snap.(InventorySnapshot)
	repo, durable := s.repo.(Inventories)
	if !ok || !durable {
		return snap.Inventory(ctx, s.limits.Records)
	}
	state, err := repo.LoadInventory(ctx, snap.Identity().Collection)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, false, err
	}
	expected := state.Revision
	if state.Source != snap.Identity() || state.Algorithm != InventoryAlgorithm {
		state = newInventory(snap.Identity())
	} else if err = state.Validate(); err != nil {
		return nil, false, err
	}
	if !state.Done {
		state, err = advanceInventory(ctx, paged, state)
		if err != nil {
			return nil, false, err
		}
		state, err = repo.SaveInventory(ctx, expected, state)
		if err != nil {
			return nil, false, err
		}
		if !state.Done {
			return nil, false, ErrPending
		}
	}
	return inventoryParts(state), true, nil
}
