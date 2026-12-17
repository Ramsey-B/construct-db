package schemacatalog

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"jsonstorage/internal/jsonprofile"
)

const RangeContributionSlice = "range-contributions-v1:" + jsonprofile.EvidenceVersion

// RangeContributions is an immutable, ordered membership proof for this turn.
// Prefixes are constructed once, in linear time; no growing unit list is stored
// with each aggregate. A changed/deleted/reordered unit changes every later prefix.
type RangeContributions struct {
	inventory string
	prefixes  []string
	count     int
	lookup    func(int) (string, error)
}

func NewRangeContributions(units []SourceUnit) (*RangeContributions, error) {
	if len(units) > MaxSourceUnits {
		return nil, jsonprofile.ErrIncomplete
	}
	p := &RangeContributions{count: len(units), prefixes: []string{InitialUnitPrefix()}}
	for i, u := range units {
		if !validUnitID(u.ID) || !validUnitID(u.Version) || u.MaxRecords < 0 || u.MaxBytes < 0 || i > 0 && units[i-1].ID >= u.ID {
			return nil, ErrNotReady
		}
		wire, _ := json.Marshal(u)
		p.prefixes = append(p.prefixes, UnitDigest(p.prefixes[i]+string(wire)))
	}
	p.inventory = p.prefixes[len(units)]
	return p, nil
}

func (p *RangeContributions) Inventory() string { return p.inventory }
func (p *RangeContributions) Matches(b RangeBuild) bool {
	return p != nil && b.Units >= 0 && p.count == b.Units && p.inventory == b.Inventory
}

func pagedRangeContributions(ctx context.Context, inv UnitInventory) (*RangeContributions, error) {
	if inv == nil || inv.Count() < 0 || !validUnitID(inv.Digest()) {
		return nil, ErrNotReady
	}
	first, err := inv.Prefix(ctx, 0)
	if err != nil {
		return nil, err
	}
	last, err := inv.Prefix(ctx, inv.Count())
	if err != nil {
		return nil, err
	}
	if first != InitialUnitPrefix() || last != inv.Digest() {
		return nil, ErrNotReady
	}
	// At most the small aggregate-cache candidate set is memoized for this turn;
	// repeated candidates for different ranges often share the same ordinal.
	cache := map[int]string{0: first, inv.Count(): last}
	var mu sync.Mutex
	return &RangeContributions{inventory: inv.Digest(), count: inv.Count(), lookup: func(i int) (string, error) {
		mu.Lock()
		if v, ok := cache[i]; ok {
			mu.Unlock()
			return v, nil
		}
		mu.Unlock()
		v, e := inv.Prefix(ctx, i)
		mu.Lock()
		if e == nil && len(cache) < 128 {
			cache[i] = v
		}
		mu.Unlock()
		return v, e
	}}, nil
}

func (p *RangeContributions) prefix(i int) (string, error) {
	if p == nil || i < 0 || i > p.count {
		return "", ErrNotReady
	}
	if p.lookup != nil {
		return p.lookup(i)
	}
	return p.prefixes[i], nil
}

// RangeAggregateSource keeps the compatibility contract for repositories/callers
// without contribution proofs. Such aggregates never enter the reusable cache.
func RangeAggregateSource(b RangeBuild, w RangeWork) (jsonprofile.Source, error) {
	s := jsonprofile.Source{Collection: b.Source.Collection, Slice: RangeUnitSlice, Snapshot: "union:" + fmt.Sprint(w.Unit)}
	if w.Unit < 0 || w.Unit > b.Units {
		return s, ErrNotReady
	}
	if w.Contributions != nil {
		if !w.Contributions.Matches(b) {
			return s, ErrNotReady
		}
		prefix, err := w.Contributions.prefix(w.Unit)
		if err != nil {
			return s, err
		}
		if !validUnitID(prefix) {
			return s, ErrNotReady
		}
		s.Snapshot = "prefix:" + prefix
	}
	return s, nil
}

// RangeReuse restores only complete prefixes of the EXACT current inventory.
// Restore is a revision-checked optimization, never publication authority.
type RangeReuse interface {
	RestoreRange(context.Context, RangeBuild, RangeWork) (RangeWork, bool, error)
}
