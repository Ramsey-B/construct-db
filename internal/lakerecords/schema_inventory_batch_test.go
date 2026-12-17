package lakerecords

import (
	"errors"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestInventoryStepBatch(t *testing.T) {
	b := nativeInventoryBuild{Revision: 7, State: nativeInventoryState{Phase: "units"}}
	advance := func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
		if b.Revision != 7 {
			t.Fatal("batch invented a durable revision")
		}
		st := b.State
		st.Count++
		return st, []nativeInventoryRow{{Ordinal: st.Count}}, nil
	}
	st, rows, steps, err := inventoryStepBatch(b, schemacatalog.RangeStepsPerTurn, advance)
	if err != nil || steps != 16 || st.Count != 16 || len(rows) != 16 || b.State.Count != 0 {
		t.Fatal(st, len(rows), steps, err)
	}
	for n, r := range rows {
		if r.Ordinal != n+1 {
			t.Fatal("lost ordered output", n, r)
		}
	}
	for _, phase := range []string{"metadata", "manifests", "deletes"} {
		b.State.Phase = phase
		_, rows, steps, err = inventoryStepBatch(b, 16, advance)
		if err != nil || steps != 1 || len(rows) != 1 {
			t.Fatal("batched dependent phase", phase, steps, err)
		}
	}
	b.State.Phase = "units"
	_, rows, steps, err = inventoryStepBatch(b, 16, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
		if b.State.Count == 2 {
			return b.State, nil, ErrEvidence
		}
		return advance(b)
	})
	if !errors.Is(err, ErrEvidence) || rows != nil || steps != 3 {
		t.Fatal("partial batch survived error", rows, steps, err)
	}
	st, rows, steps, err = inventoryStepBatch(b, 16, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
		b.State.Phase = "ready"
		return b.State, nil, nil
	})
	if err != nil || st.Phase != "ready" || steps != 1 || len(rows) != 0 {
		t.Fatal("advanced beyond completed root", st, steps, err)
	}
}

func TestInventoryEntryBatchBounds(t *testing.T) {
	for _, width := range []int{1, 9, 64, 128, 129} {
		b := nativeInventoryBuild{State: nativeInventoryState{Phase: "entries"}}
		advance := func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
			b.State.ManifestsDone++
			b.State.Files += int64(width)
			return b.State, make([]nativeInventoryRow, width), nil
		}
		st, rows, steps, err := inventoryStepBatch(b, 16, advance)
		if width > 128 {
			if !errors.Is(err, ErrQueryBudget) || rows != nil {
				t.Fatal("oversize page admitted", err)
			}
			continue
		}
		want := min(16, 128/width)
		attempts := want
		if want < 16 && want*width < 128 {
			attempts++
		}
		if err != nil || steps != attempts || len(rows) != want*width || st.Files != int64(len(rows)) || st.ManifestsDone != int64(want) {
			t.Fatal("lost entry cursor or exceeded checkpoint bound", width, st, len(rows), steps, err)
		}
		// The deferred overflow page is the first page of the next batch.
		b.State = st
		next, _, _, err := inventoryStepBatch(b, 1, advance)
		if err != nil || next.ManifestsDone != int64(want+1) {
			t.Fatal("overflow page skipped", next, err)
		}
	}
	for _, phase := range []string{"entries", "units"} {
		b := nativeInventoryBuild{State: nativeInventoryState{Phase: phase}}
		calls := 0
		_, rows, steps, err := inventoryStepBatch(b, 16, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
			calls++
			if calls == 3 {
				return b.State, nil, ErrEvidence
			}
			return b.State, []nativeInventoryRow{{}}, nil
		})
		if !errors.Is(err, ErrEvidence) || rows != nil || steps != 3 {
			t.Fatal("partial batch survived corruption", phase, err)
		}
		calls = 0
		st, _, steps, err := inventoryStepBatch(b, 16, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
			calls++
			b.State.Phase = "deletes"
			return b.State, nil, nil
		})
		if err != nil || steps != 1 || calls != 1 || st.Phase != "deletes" {
			t.Fatal("crossed phase dependency", phase, err)
		}
	}
}
