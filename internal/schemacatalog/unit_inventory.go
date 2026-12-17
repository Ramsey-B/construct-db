package schemacatalog

import (
	"context"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
)

// UnitInventory is an immutable, complete ordered inventory. Implementations
// persist entries/prefixes separately; neither call may load the whole inventory.
// Prefix(0) is the seed and Prefix(Count()) is Digest(). Unit uses zero-based ordinals.
type UnitInventory interface {
	Count() int
	Digest() string
	Unit(context.Context, int) (SourceUnit, error)
	Prefix(context.Context, int) (string, error)
}

// PagedUnitSnapshot advances a bounded amount of durable discovery per call.
// ErrPending means more work, not unsupported layout or incomplete query authority.
// omitEmpty may return true ONLY for a validated immutable whole-domain zero proof.
// Its limits are part of the durable inventory identity. Newly learned zero proofs
// need not alter an already completed inventory; retaining an empty unit is exact.
type PagedUnitSnapshot interface {
	PrepareUnitInventory(context.Context, jsonprofile.Limits, func(SourceUnit) (bool, error)) (UnitInventory, bool, error)
}

func InitialUnitPrefix() string { return UnitDigest(RangeContributionSlice) }

// ExtendUnitPrefix is shared by durable builders and readers. It binds the full
// immutable unit descriptor, not just the data filename.
func ExtendUnitPrefix(prefix, previousID string, unit SourceUnit) (string, error) {
	if !validUnitID(prefix) || !validUnitID(unit.ID) || !validUnitID(unit.Version) || unit.MaxRecords < 0 || unit.MaxBytes < 0 || unit.ID <= previousID {
		return "", ErrNotReady
	}
	wire, _ := json.Marshal(unit)
	return UnitDigest(prefix + string(wire)), nil
}

type sliceUnitInventory struct {
	units []SourceUnit
	proof *RangeContributions
}

func (s sliceUnitInventory) Count() int     { return len(s.units) }
func (s sliceUnitInventory) Digest() string { return s.proof.Inventory() }
func (s sliceUnitInventory) Unit(_ context.Context, i int) (SourceUnit, error) {
	if i < 0 || i >= len(s.units) {
		return SourceUnit{}, ErrNotReady
	}
	return s.units[i], nil
}
func (s sliceUnitInventory) Prefix(_ context.Context, i int) (string, error) {
	if i < 0 || i >= len(s.proof.prefixes) {
		return "", ErrNotReady
	}
	return s.proof.prefixes[i], nil
}

func (s *Service) rangeInventory(ctx context.Context, snap UnitSnapshot, repo RangeRepository) (UnitInventory, bool, error) {
	omit := func(u SourceUnit) (bool, error) {
		emptyRepo, ok := repo.(EmptyRangeUnits)
		if !ok {
			return false, nil
		}
		source := jsonprofile.Source{Collection: snap.Identity().Collection, Slice: RangeUnitSlice, Snapshot: u.Version}
		state, err := emptyRepo.LoadEmptyRangeUnit(ctx, source.Collection, u.ID)
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		empty, err := completeEmptyRangeUnit(state, source, s.limits)
		if err == nil && empty {
			_, err = partitionRangeDigest(snap, u, state, 0, nil)
		}
		return empty, err
	}
	if paged, ok := snap.(PagedUnitSnapshot); ok {
		inv, supported, err := paged.PrepareUnitInventory(ctx, s.limits, omit)
		if err != nil || !supported {
			return inv, supported, err
		}
		if inv == nil {
			return nil, true, ErrNotReady
		}
		// One bounded inventory page can refresh newly learned zero proofs each
		// turn. Large inventories remain streamed; this is an optimization bound,
		// never a source-size limit or permission to omit unproved contributors.
		if inv.Count() > 128 {
			return inv, true, nil
		}
		if inv.Count() < 0 {
			return nil, true, ErrNotReady
		}
		var units []SourceUnit
		for n := 0; n < inv.Count(); n++ {
			u, e := inv.Unit(ctx, n)
			if e != nil {
				return nil, true, e
			}
			units = append(units, u)
		}
		proof, e := NewRangeContributions(units)
		if e != nil || proof.Inventory() != inv.Digest() {
			return nil, true, ErrNotReady
		}
		active := make([]SourceUnit, 0, len(units))
		for _, u := range units {
			empty, e := omit(u)
			if e != nil {
				return nil, true, e
			}
			if !empty {
				active = append(active, u)
			}
		}
		proof, e = NewRangeContributions(active)
		return sliceUnitInventory{active, proof}, true, e
	}
	units, supported, err := snap.Units(ctx)
	if err != nil || !supported {
		return nil, supported, err
	}
	// Preserve the bounded legacy interface; only the paged port removes the cap.
	if _, err = NewRangeContributions(units); err != nil {
		return nil, true, err
	}
	active := make([]SourceUnit, 0, len(units))
	for _, u := range units {
		empty, e := omit(u)
		if e != nil {
			return nil, true, e
		}
		if !empty {
			active = append(active, u)
		}
	}
	proof, err := NewRangeContributions(active)
	return sliceUnitInventory{active, proof}, true, err
}
