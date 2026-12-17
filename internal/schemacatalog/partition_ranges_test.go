package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestPartitionRangeMembership(t *testing.T) {
	ctx := context.Background()
	src := &incrementalSource{docs: map[string]string{}, revision: 1}
	for i := 0; len(src.docs) < 130; i++ {
		id := fmt.Sprintf("id-%05d", i)
		if RecordPartition(id) == "0" {
			src.docs[id] = `{"n":1}`
		}
	}
	snapshot, _ := src.Open(ctx, testCollection)
	base := snapshot.(PartitionSnapshot)
	parts, _, _ := base.Inventory(ctx, 1000)
	snap, err := newPartitionRangeSnapshot(base, parts)
	if err != nil {
		t.Fatal(err)
	}
	units, complete, err := snap.Units(ctx)
	if err != nil || !complete || len(units) != 16 {
		t.Fatal(units, complete, err)
	}
	var unit SourceUnit
	for i, u := range units {
		if i > 0 && units[i-1].ID >= u.ID {
			t.Fatal("unordered units")
		}
		if u.MaxRecords == 130 {
			unit = u
		}
	}
	first, err := snap.UnitPage(ctx, unit, "", 128)
	if err != nil || first.Done || len(first.Records) != 128 {
		t.Fatal(first, err)
	}
	digest, err := partitionRangeDigest(snap, unit, RangeUnit{}, 0, &first)
	if err != nil {
		t.Fatal(err)
	}
	state := RangeUnit{Cursor: first.Records[127].ID, Digest: digest}
	// Recreate the adapter and resume a persisted partial partition.
	snap, err = newPartitionRangeSnapshot(base, parts)
	if err != nil {
		t.Fatal(err)
	}
	last, err := snap.UnitPage(ctx, unit, state.Cursor, 128)
	if err != nil || !last.Done || len(last.Records) != 2 {
		t.Fatal(last, err)
	}
	digest, err = partitionRangeDigest(snap, unit, state, 128, &last)
	if err != nil {
		t.Fatal(err)
	}
	done := RangeUnit{Cursor: last.Records[1].ID, Digest: digest, Done: true}
	if _, err = partitionRangeDigest(snap, unit, done, 130, nil); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*RecordPage){
		"missing":         func(p *RecordPage) { p.Records = p.Records[:1] },
		"extra":           func(p *RecordPage) { p.Records = append(p.Records, p.Records[1]) },
		"reordered":       func(p *RecordPage) { p.Records[0], p.Records[1] = p.Records[1], p.Records[0] },
		"duplicate":       func(p *RecordPage) { p.Records[1] = p.Records[0] },
		"changed version": func(p *RecordPage) { p.Records[0].Version = "changed" },
		"empty version":   func(p *RecordPage) { p.Records[0].Version = "" },
		"wrong partition": func(p *RecordPage) { p.Records[1].ID = "zz-wrong-partition" },
	} {
		t.Run(name, func(t *testing.T) {
			p := last
			p.Records = append([]InferenceRecord(nil), last.Records...)
			mutate(&p)
			if _, e := partitionRangeDigest(snap, unit, state, 128, &p); e != ErrNotReady {
				t.Fatal(e)
			}
		})
	}
	for name, bad := range map[string]RangeUnit{
		"missing digest":       {Cursor: state.Cursor},
		"invalid digest":       {Cursor: state.Cursor, Digest: []byte("bad")},
		"missing cursor":       {Digest: state.Digest},
		"premature completion": {Cursor: state.Cursor, Digest: state.Digest, Done: true},
	} {
		t.Run(name, func(t *testing.T) {
			if _, e := partitionRangeDigest(snap, unit, bad, 128, nil); e != ErrNotReady {
				t.Fatal(e)
			}
		})
	}
	if _, e := partitionRangeDigest(snap, unit, done, 129, nil); e != ErrNotReady {
		t.Fatal("wrong saved count", e)
	}
	if _, e := partitionRangeDigest(snap, unit, done, 130, &last); e != ErrNotReady {
		t.Fatal("page after completion", e)
	}
	changed := append([]Partition(nil), parts...)
	changed[0].Version = UnitDigest("new inventory")
	other, _ := newPartitionRangeSnapshot(base, changed)
	if _, e := other.UnitPage(ctx, unit, "", 128); e != ErrNotReady {
		t.Fatal("stale descriptor", e)
	}
	changed[0].Records++
	newer, _ := newPartitionRangeSnapshot(base, changed)
	if reflect.DeepEqual(other.units, newer.units) {
		t.Fatal("record count not bound to identity")
	}
	for _, bad := range [][]Partition{parts[:15], append([]Partition{parts[1]}, parts[1:]...)} {
		if _, e := newPartitionRangeSnapshot(base, bad); e != ErrNotReady {
			t.Fatal("malformed inventory", e)
		}
	}
}

func TestPartitionRangeZeroProofMembership(t *testing.T) {
	ctx := context.Background()
	src := &incrementalSource{docs: map[string]string{"record": `{"n":1}`}, revision: 1}
	snapshot, _ := src.Open(ctx, testCollection)
	base := snapshot.(PartitionSnapshot)
	parts, _, _ := base.Inventory(ctx, 1000)
	snap, err := newPartitionRangeSnapshot(base, parts)
	if err != nil {
		t.Fatal(err)
	}
	limits := jsonprofile.DefaultLimits()
	s := &Service{limits: limits}
	for _, u := range snap.units {
		source := jsonprofile.Source{Collection: testCollection, Slice: RangeUnitSlice, Snapshot: u.Version}
		p, _ := jsonprofile.NewRange(source, limits, jsonprofile.FieldRange{})
		e, _ := p.Evidence("")
		wire, _ := e.EncodePrivate()
		repo := &zeroInventoryRepo{state: RangeUnit{Source: source, Done: true, Evidence: wire}}
		inv, _, err := s.rangeInventory(ctx, snap, repo)
		if u.MaxRecords > 0 {
			if err != ErrNotReady {
				t.Fatal("nonempty partition omitted by zero proof", err)
			}
		} else {
			if err != nil || inv.Count() != 15 {
				t.Fatal("empty partition not omitted", err)
			}
			repo.state.Digest = []byte("corrupt")
			if _, _, err = s.rangeInventory(ctx, snap, repo); err != ErrNotReady {
				t.Fatal("corrupt zero proof accepted", err)
			}
		}
	}
}

type compatibilityDispatchSource struct {
	Source
	snapshot Snapshot
}

func (s compatibilityDispatchSource) Open(context.Context, jsonprofile.Collection) (Snapshot, error) {
	return s.snapshot, nil
}

type compatibilityDispatchSnapshot struct{ PartitionSnapshot }

func (compatibilityDispatchSnapshot) Units(context.Context) ([]SourceUnit, bool, error) {
	panic("unsupported paged layout must not retry the legacy whole-file inventory")
}
func (compatibilityDispatchSnapshot) UnitPage(context.Context, SourceUnit, string, int) (RecordPage, error) {
	panic("unsupported native layout")
}
func (compatibilityDispatchSnapshot) PrepareUnitInventory(context.Context, jsonprofile.Limits, func(SourceUnit) (bool, error)) (UnitInventory, bool, error) {
	return nil, false, nil
}
func (compatibilityDispatchSnapshot) Inventory(context.Context, int64) ([]Partition, bool, error) {
	return nil, false, ErrConflict // proves dispatch reached the exact fallback inventory
}

type compatibilityDispatchRepository struct {
	unitMemory
	RangeRepository
}

func TestPartitionRangeDispatchSkipsLegacyNativeRetry(t *testing.T) {
	ctx := context.Background()
	src := &incrementalSource{revision: 1}
	snap, _ := src.Open(ctx, testCollection)
	source := compatibilityDispatchSource{snapshot: compatibilityDispatchSnapshot{snap.(PartitionSnapshot)}}
	service, err := New(source, &compatibilityDispatchRepository{}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Refresh(ctx, testCollection); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}
