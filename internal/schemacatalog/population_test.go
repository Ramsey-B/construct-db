package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"strconv"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type generatedInventory struct {
	Snapshot
	count int64
	calls int
}

func (s *generatedInventory) Identity() jsonprofile.Source {
	return jsonprofile.Source{Collection: testCollection, Slice: "current", Snapshot: "generated"}
}
func (s *generatedInventory) InventoryPage(_ context.Context, after string, limit int) (InventoryPage, error) {
	s.calls++
	start := int64(0)
	if after != "" {
		n, err := strconv.ParseInt(after, 10, 64)
		if err != nil {
			return InventoryPage{}, err
		}
		start = n + 1
	}
	end := min(s.count, start+int64(limit))
	p := InventoryPage{Done: end == s.count}
	for i := start; i < end; i++ {
		p.Records = append(p.Records, InventoryRecord{ID: fmt.Sprintf("%016d", i), Version: "v1"})
	}
	return p, nil
}

func TestInventoryPopulationBeyondDefault(t *testing.T) {
	const count = 1000129
	snap := &generatedInventory{count: count}
	state := newInventory(snap.Identity())
	maxBytes := 0
	for n := 0; n < 246 && !state.Done; n++ {
		before := state.Records
		var err error
		state, err = advanceInventory(context.Background(), snap, state)
		if err != nil || state.Records-before > InventoryPageRecords {
			t.Fatal(err)
		}
		wire, err := json.Marshal(state)
		if err != nil || len(wire) > 65536 {
			t.Fatal("unbounded checkpoint", len(wire), err)
		}
		maxBytes = max(maxBytes, len(wire))
		// Every turn rehydrates its private digest states, rather than retaining a
		// population-sized in-memory list or relying on a warm worker.
		state = InventoryCheckpoint{}
		if json.Unmarshal(wire, &state) != nil || state.Validate() != nil {
			t.Fatal("checkpoint restart")
		}
	}
	if !state.Done || state.Records != count || snap.calls != 245 || state.Cursor != fmt.Sprintf("%016d", count-1) {
		t.Fatal("truncated population", state.Records, snap.calls)
	}
	var total int64
	oracle := make([]hash.Hash, 16)
	counts := make([]int64, 16)
	for i := range oracle {
		oracle[i] = sha256.New()
	}
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("%016d", i)
		h := sha256.Sum256([]byte(id))
		partition := h[0] >> 4
		counts[partition]++
		// Independent token encoding, without the production membership helper.
		fmt.Fprintf(oracle[partition], "[\"%s\",\"v1\"]\n", id)
	}
	for i, part := range inventoryParts(state) {
		if part.Records != counts[i] || part.Version != hex.EncodeToString(oracle[i].Sum(nil)) {
			t.Fatal("membership oracle mismatch", i)
		}
		total += part.Records
	}
	if total != count {
		t.Fatal(total)
	}
	t.Logf("generated identities=%d pages=%d max_checkpoint_bytes=%d", count, snap.calls, maxBytes)
}

func TestInventoryPopulationCountersAndUpgrade(t *testing.T) {
	snap := &generatedInventory{count: 2}
	state := newInventory(snap.Identity())
	state.Cursor = "0000000000000000"
	state.Records = 10000001
	state.Partitions[0].Records = state.Records
	// Synthetic boundary accounting, not a physical ten-million-row traversal.
	if state.Validate() != nil {
		t.Fatal("old maximum retained")
	}
	out, err := advanceInventory(context.Background(), snap, state)
	if err != nil || out.Records != 10000002 || !out.Done {
		t.Fatal(out.Records, err)
	}
	state.Records, state.Partitions[0].Records = math.MaxInt64, math.MaxInt64
	if _, err = advanceInventory(context.Background(), snap, state); err != ErrNotReady {
		t.Fatal("overflow accepted", err)
	}
	state.Partitions[1].Records = 1
	if state.Validate() == nil {
		t.Fatal("partition sum overflow accepted")
	}
	for _, tc := range []struct {
		reasons []string
		want    bool
	}{
		{[]string{"source_record_budget"}, true},
		{[]string{"field_range_incomplete", "record_count_budget"}, true},
		{[]string{"population_stream_incomplete", "source_record_budget"}, false},
		{[]string{"invalid_json"}, false},
	} {
		if needsPopulationUpgrade(jsonprofile.Summary{Reasons: tc.reasons}) != tc.want {
			t.Fatal(tc)
		}
	}
	if needsPopulationUpgrade(jsonprofile.Summary{Complete: true, Reasons: []string{"source_record_budget"}}) {
		t.Fatal("complete generation retried")
	}
}

func TestInventoryOldAlgorithmRebuild(t *testing.T) {
	src, repo := inventoryFixture(129)
	snap, _ := src.Open(context.Background(), testCollection)
	repo.inventory = InventoryCheckpoint{Revision: 7, Source: snap.Identity(), Algorithm: PartitionAlgorithm + ":inventory-v1", Done: true, Records: 1}
	s, _ := New(src, repo, jsonprofile.DefaultLimits())
	if _, _, err := s.inventory(context.Background(), snap.(PartitionSnapshot)); err != ErrPending {
		t.Fatal(err)
	}
	if repo.inventory.Revision != 8 || repo.inventory.Algorithm != InventoryAlgorithm || repo.inventory.Records != 128 || repo.inventory.Done {
		t.Fatal("old prefix trusted")
	}
	parts, complete, err := s.inventory(context.Background(), snap.(PartitionSnapshot))
	if err != nil || !complete || len(parts) != 16 || repo.inventory.Records != 129 {
		t.Fatal("rebuild", err)
	}
}

func TestPartitionPopulationCounterOverflow(t *testing.T) {
	ctx := context.Background()
	src := &incrementalSource{revision: 1, docs: map[string]string{}}
	var ids []string
	for n := 0; len(ids) < 2; n++ {
		id := fmt.Sprintf("r-%06d", n)
		if RecordPartition(id) == "0" {
			ids = append(ids, id)
			src.docs[id] = `{}`
		}
	}
	snapshot, _ := src.Open(ctx, testCollection)
	base := snapshot.(PartitionSnapshot)
	parts, _, _ := base.Inventory(ctx, 10)
	parts[0].Records = math.MaxInt64
	snap, err := newPartitionRangeSnapshot(base, parts)
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
	for _, u := range snap.units {
		if u.MaxRecords != math.MaxInt64 {
			continue
		}
		state := RangeUnit{Cursor: ids[0], Digest: digest}
		page := RecordPage{Records: []InferenceRecord{{ID: ids[1], Version: "v1"}}}
		if _, err = partitionRangeDigest(snap, u, state, math.MaxInt64, &page); err != ErrNotReady {
			t.Fatal("partition count wrapped", err)
		}
		return
	}
	t.Fatal("missing synthetic large partition")
}
