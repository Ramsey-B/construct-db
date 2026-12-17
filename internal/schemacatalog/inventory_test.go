package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type inventoryMemory struct {
	incrementalMemory
	inventory     InventoryCheckpoint
	loseInventory bool
}

func (r *inventoryMemory) LoadInventory(_ context.Context, c jsonprofile.Collection) (InventoryCheckpoint, error) {
	if r.inventory.Revision == 0 {
		return InventoryCheckpoint{}, ErrNotFound
	}
	if r.inventory.Source.Collection != c {
		return InventoryCheckpoint{}, ErrNotReady
	}
	return r.inventory, nil
}
func (r *inventoryMemory) SaveInventory(_ context.Context, expected int64, v InventoryCheckpoint) (InventoryCheckpoint, error) {
	if expected != r.inventory.Revision {
		return InventoryCheckpoint{}, ErrConflict
	}
	if err := v.Validate(); err != nil {
		return InventoryCheckpoint{}, err
	}
	v.Revision = expected + 1
	r.inventory = v
	if r.loseInventory {
		r.loseInventory = false
		return InventoryCheckpoint{}, errors.New("inventory reply lost")
	}
	return v, nil
}

type inventorySource struct {
	incrementalSource
	metadataReads int
	cursors       []string
	bad           string
}

func (s *inventorySource) Open(ctx context.Context, c jsonprofile.Collection) (Snapshot, error) {
	v, err := s.incrementalSource.Open(ctx, c)
	if err != nil {
		return nil, err
	}
	return &inventorySnapshot{v.(*incrementalSnapshot), s}, nil
}

type inventorySnapshot struct {
	*incrementalSnapshot
	owner *inventorySource
}

func (s *inventorySnapshot) InventoryPage(_ context.Context, after string, limit int) (InventoryPage, error) {
	// Force page boundaries with a small fixture, without shrinking production
	// metadata pages to the raw-JSON page size.
	if limit > 128 {
		limit = 128
	}
	s.owner.cursors = append(s.owner.cursors, after)
	p := InventoryPage{Done: true}
	for _, r := range s.records {
		if r.ID <= after {
			continue
		}
		if len(p.Records) == limit {
			p.Done = false
			break
		}
		p.Records = append(p.Records, InventoryRecord{r.ID, r.Version})
	}
	s.owner.metadataReads += len(p.Records)
	switch s.owner.bad {
	case "empty":
		return InventoryPage{}, nil
	case "duplicate":
		p.Records = append(p.Records, p.Records[0])
	case "backwards":
		p.Records[0].ID = after
	case "invalid":
		p.Records[0].Version = ""
	case "oversized":
		for len(p.Records) <= limit {
			p.Records = append(p.Records, p.Records[0])
		}
	case "bytes":
		p.Records = nil
		for i := 0; i < 257; i++ {
			p.Records = append(p.Records, InventoryRecord{fmt.Sprintf("%04d", i) + strings.Repeat("x", 4092), strings.Repeat("a", 64)})
		}
	}
	return p, nil
}

func inventoryFixture(n int) (*inventorySource, *inventoryMemory) {
	s := &inventorySource{incrementalSource: incrementalSource{revision: 1, docs: map[string]string{}}}
	for i := 0; i < n; i++ {
		s.docs[fmt.Sprintf("r-%06d", i)] = `{"n":3,"a":[{"x":"v"}]}`
	}
	return s, &inventoryMemory{}
}

func TestInventoryResumeReuseAndSnapshotReset(t *testing.T) {
	ctx := context.Background()
	src, repo := inventoryFixture(275)
	repo.loseInventory = true
	service := func() *Service {
		s, e := New(src, repo, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	if _, e := service().Refresh(ctx, testCollection); e == nil || errors.Is(e, ErrPending) {
		t.Fatal("lost reply", e)
	}
	if src.metadataReads != 128 || src.reads != 0 || repo.inventory.Records != 128 {
		t.Fatal("not a bounded discovery-only turn")
	}
	if _, e := repo.Load(ctx, testCollection); !errors.Is(e, ErrNotFound) {
		t.Fatal("pending authorized", e)
	}
	finish := func() Generation {
		for i := 0; i < 24; i++ {
			g, e := service().Refresh(ctx, testCollection)
			if errors.Is(e, ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			return g
		}
		t.Fatal("did not finish")
		return Generation{}
	}
	g := finish()
	if !g.Profile.Complete || g.Profile.RecordsSeen != 275 || src.metadataReads != 275 || src.reads != 275 || len(src.cursors) != 3 {
		t.Fatal("replayed inventory", src.metadataReads, src.reads, src.cursors)
	}
	if src.cursors[1] != "r-000127" || src.cursors[2] != "r-000255" {
		t.Fatal(src.cursors)
	}
	snap, _ := src.Open(ctx, testCollection)
	want, _, _ := snap.(PartitionSnapshot).Inventory(ctx, 1000)
	if !reflect.DeepEqual(want, inventoryParts(repo.inventory)) {
		t.Fatal("page digests differ from complete inventory oracle")
	}
	finish()
	if src.metadataReads != 275 {
		t.Fatal("ready source rescanned")
	}
	// A fresh snapshot cannot reuse discovery, but unchanged membership can
	// still reuse all completed raw-profile partitions.
	src.revision++
	finish()
	if src.metadataReads != 550 || src.reads != 275 {
		t.Fatal("snapshot reset/profile reuse", src.metadataReads, src.reads)
	}
	old := repo.inventory
	if _, e := repo.SaveInventory(ctx, old.Revision-1, old); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}

func TestInventoryChangesDuringDiscoveryAndBudget(t *testing.T) {
	ctx := context.Background()
	src, repo := inventoryFixture(129)
	s, _ := New(src, repo, jsonprofile.DefaultLimits())
	if _, e := s.Refresh(ctx, testCollection); !errors.Is(e, ErrPending) {
		t.Fatal(e)
	}
	delete(src.docs, "r-000000")
	src.revision++
	for i := 0; i < 16; i++ {
		g, e := s.Refresh(ctx, testCollection)
		if errors.Is(e, ErrPending) {
			continue
		}
		if e != nil || !g.Profile.Complete || g.Profile.RecordsSeen != 128 {
			t.Fatal(g, e)
		}
		break
	}
	if src.metadataReads != 256 || len(src.cursors) != 2 || src.cursors[1] != "" {
		t.Fatal("mixed cut", src.cursors, src.metadataReads)
	}
	// Records bounds each profiling batch, not durable inventory population.
	limits := jsonprofile.DefaultLimits()
	limits.Records = 1
	s, _ = New(src, repo, limits)
	finished := false
	for i := 0; i < 160; i++ {
		before := src.reads
		g, e := s.Refresh(ctx, testCollection)
		if src.reads-before > InferencePagesPerTurn {
			t.Fatal("unbounded raw work")
		}
		if errors.Is(e, ErrPending) {
			continue
		}
		if e != nil || !g.Profile.Complete || g.Profile.RecordsSeen != 128 {
			t.Fatal(g, e)
		}
		finished = true
		break
	}
	if !finished || src.metadataReads != 256 {
		t.Fatal("batch limit changed population or inventory reuse")
	}
}

func TestInventoryRejectsMalformedPagesAndCheckpoints(t *testing.T) {
	ctx := context.Background()
	for _, bad := range []string{"empty", "duplicate", "backwards", "invalid", "oversized", "bytes"} {
		t.Run(bad, func(t *testing.T) {
			src, repo := inventoryFixture(2)
			src.bad = bad
			s, _ := New(src, repo, jsonprofile.DefaultLimits())
			if _, e := s.Refresh(ctx, testCollection); !errors.Is(e, ErrNotReady) {
				t.Fatal(e)
			}
			if repo.inventory.Revision != 0 || src.reads != 0 {
				t.Fatal("bad page persisted")
			}
		})
	}
	src, _ := inventoryFixture(2)
	snap, _ := src.Open(ctx, testCollection)
	for _, bad := range []string{"count", "digest", "cursor", "parts"} {
		t.Run(bad, func(t *testing.T) {
			v := newInventory(snap.Identity())
			switch bad {
			case "count":
				v.Partitions[0].Records = 1
			case "digest":
				v.Partitions[0].Digest = []byte("bad")
			case "cursor":
				v.Cursor = "unproved"
			case "parts":
				v.Partitions = v.Partitions[:15]
			}
			if v.Validate() == nil {
				t.Fatal("bad state accepted")
			}
		})
	}
}
