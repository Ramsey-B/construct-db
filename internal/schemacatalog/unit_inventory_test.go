package schemacatalog

import (
	"context"
	"fmt"
	"jsonstorage/internal/jsonprofile"
	"testing"
)

type countingInventory struct{ calls int }

func (i *countingInventory) Count() int     { return 1000000 }
func (i *countingInventory) Digest() string { return UnitDigest("1000000") }
func (i *countingInventory) Unit(context.Context, int) (SourceUnit, error) {
	panic("prefix lookup must not enumerate units")
}

type fixedPagedInventory struct {
	UnitSnapshot
	id  jsonprofile.Source
	inv UnitInventory
}

func (s fixedPagedInventory) Identity() jsonprofile.Source { return s.id }
func (s fixedPagedInventory) PrepareUnitInventory(context.Context, jsonprofile.Limits, func(SourceUnit) (bool, error)) (UnitInventory, bool, error) {
	return s.inv, true, nil
}

type zeroInventoryRepo struct {
	RangeRepository
	state RangeUnit
}

func (r *zeroInventoryRepo) LoadEmptyRangeUnit(context.Context, jsonprofile.Collection, string) (RangeUnit, error) {
	return r.state, nil
}

func TestPagedInventoryRefreshesBoundedZeroProofs(t *testing.T) {
	ctx := context.Background()
	limits := jsonprofile.DefaultLimits()
	id := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "current", Snapshot: "cut"}
	u := SourceUnit{ID: fmt.Sprintf("%064x", 1), Version: UnitDigest("version"), MaxRecords: 1}
	proof, _ := NewRangeContributions([]SourceUnit{u})
	snap := fixedPagedInventory{id: id, inv: sliceUnitInventory{[]SourceUnit{u}, proof}}
	repo := &zeroInventoryRepo{}
	s := &Service{limits: limits}
	inv, ok, e := s.rangeInventory(ctx, snap, repo)
	if e != nil || !ok || inv.Count() != 1 {
		t.Fatal("unproved zero omitted", e)
	}
	unitSource := jsonprofile.Source{Collection: id.Collection, Slice: RangeUnitSlice, Snapshot: u.Version}
	p, _ := jsonprofile.NewRange(unitSource, limits, jsonprofile.FieldRange{})
	evidence, _ := p.Evidence("")
	wire, _ := evidence.EncodePrivate()
	repo.state = RangeUnit{Source: unitSource, Done: true, Evidence: wire}
	inv, ok, e = s.rangeInventory(ctx, snap, repo)
	if e != nil || !ok || inv.Count() != 0 {
		t.Fatal("new exact zero proof ignored", e)
	}
	u.Version = UnitDigest("changed deletion")
	proof, _ = NewRangeContributions([]SourceUnit{u})
	snap.inv = sliceUnitInventory{[]SourceUnit{u}, proof}
	inv, _, e = s.rangeInventory(ctx, snap, repo)
	if e != nil || inv.Count() != 1 {
		t.Fatal("stale zero proof omitted current unit", e)
	}
	large := &countingInventory{}
	snap.inv = large
	inv, _, e = s.rangeInventory(ctx, snap, repo)
	if e != nil || inv.Count() != 1000000 || large.calls != 0 {
		t.Fatal("large inventory materialized", e)
	}
}
func (i *countingInventory) Prefix(_ context.Context, n int) (string, error) {
	i.calls++
	if n == 0 {
		return InitialUnitPrefix(), nil
	}
	return UnitDigest(fmt.Sprint(n)), nil
}

func TestPagedRangeContributionsConstantLookups(t *testing.T) {
	i := &countingInventory{}
	p, e := pagedRangeContributions(context.Background(), i)
	if e != nil {
		t.Fatal(e)
	}
	b := RangeBuild{Units: i.Count(), Inventory: i.Digest()}
	if !p.Matches(b) || len(p.prefixes) != 0 || i.calls != 2 {
		t.Fatal("materialized inventory", i.calls)
	}
	s, e := RangeAggregateSource(b, RangeWork{Unit: 700000, Contributions: p})
	if e != nil || s.Snapshot != "prefix:"+UnitDigest("700000") || i.calls != 3 {
		t.Fatal("unbounded lookup", e, i.calls)
	}
	b.Inventory = UnitDigest("another")
	if _, e = RangeAggregateSource(b, RangeWork{Unit: 1, Contributions: p}); e == nil {
		t.Fatal("wrong inventory accepted")
	}
	if _, e = ExtendUnitPrefix(InitialUnitPrefix(), "", SourceUnit{ID: "invalid"}); e == nil {
		t.Fatal("invalid unit accepted")
	}
}
