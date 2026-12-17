package lakerecords

import (
	"fmt"
	"sort"
)

// Keep only the union of candidate paths. Subtract every retained snapshot;
// stopping early is safe only when nothing can be deleted. No approximate
// membership or snapshot sampling may establish deletion authority.
const fieldValueReclaimSnapshots = 16

// A bit records every proposed expired snapshot that still references a file.
// If the binding will not fit, keeping a suffix of snapshots also keeps every
// file referenced by that suffix. No second manifest scan or larger budget is
// needed to select the largest fitting prefix.
func fieldValueReclaimCandidateSelection(expire, retain []int64, scan func(int64, func(string) error) error, split bool) ([]string, int, error) {
	if len(expire) == 0 || len(expire) > fieldValueReclaimSnapshots {
		return nil, 0, ErrEvidence
	}
	candidates := map[string]uint16{}
	for i, id := range expire {
		if err := scan(id, func(path string) error {
			candidates[path] |= uint16(1) << i
			if len(candidates) > fieldValueReclaimEntries {
				return ErrQueryBudget
			}
			return nil
		}); err != nil {
			return nil, 0, err
		}
	}
	for _, id := range retain {
		if len(candidates) == 0 {
			break
		}
		if err := scan(id, func(path string) error { delete(candidates, path); return nil }); err != nil {
			return nil, 0, err
		}
	}
	return fieldValueReclaimBoundCandidates(candidates, len(expire), split)
}

func fieldValueReclaimBoundCandidates(candidates map[string]uint16, snapshots int, split bool) ([]string, int, error) {
	for n := snapshots; n > 0; n-- {
		selected := uint16((uint32(1) << n) - 1)
		count := 0
		for _, refs := range candidates {
			if refs & ^selected == 0 {
				count++
			}
		}
		if count > maxCleanupObjectBinding {
			if split && n > 1 {
				continue
			}
			return nil, 0, fmt.Errorf("field reclaim candidate bindings %d exceed %d: %w", count, maxCleanupObjectBinding, ErrQueryBudget)
		}
		paths := make([]string, 0, count)
		for path, refs := range candidates {
			if refs & ^selected == 0 {
				paths = append(paths, path)
			}
		}
		sort.Strings(paths)
		return paths, n, nil
	}
	return nil, 0, ErrEvidence
}

// The commit threshold starts a cycle. A single coverage publication can
// create multiple snapshots. Even one remaining pre-compaction snapshot
// can keep every replaced file live. Finish the cycle in bounded turns.
func fieldValueReclaimDebt(job CleanupJob) int {
	protected := map[int64]bool{job.Selection.Base.SnapshotID: true}
	for _, cut := range job.Protected {
		protected[cut.SnapshotID] = true
	}
	for _, id := range job.Selection.RetainedSnapshots {
		if !protected[id] {
			return fieldValueReclaimThreshold
		}
	}
	return 0
}
