package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
)

// Compare immutable manifest identities before opening their file inventories.
// A manifest referenced by any retained snapshot cannot supply a deletable file.
// Different manifests can reference the same file, so exclusive manifests still
// require the exact retained-file subtraction. The inventory has a fixed memory
// budget; overflow uses the existing bounded streaming proof.
func fieldValueReclaimManifestSelection(ctx context.Context, db *sql.DB, base TableSnapshot, metadata retentionMetadata, expire, retain []int64, budget int, split bool) ([]string, int, error) {
	if len(expire) == 0 || len(expire) > fieldValueReclaimSnapshots {
		return nil, 0, ErrEvidence
	}

	inventory, err := fieldValueReclaimManifestInventory(ctx, db, base, metadata, expire, retain, budget)
	if errors.Is(err, errReclaimManifestInventoryFull) {
		inventory.manifests = nil
		w, e := fieldValueReclaimWalk(base, metadata, expire, retain)
		if e != nil {
			return nil, 0, e
		}
		return fieldValueReclaimStreamSelection(ctx, db, w, expire, retain, inventory.observations, split)
	}
	if err != nil {
		return nil, 0, err
	}
	candidates := map[string]uint16{}
	scan := func(m retentionManifest, visit func(string) error) error {
		// Start at an already validated manifest. This uses the same paged entry
		// validator as ordinary retention without reopening its manifest list.
		w := retentionWalk{Version: 2, Job: CleanupJob{Selection: RetentionSelection{Base: base}},
			Scans: []TableSnapshot{base, base}, Lists: []string{m.Path, m.Path}, CandidateScans: 1,
			Manifest: m.Path, ManifestBytes: m.Bytes}
		for w.Manifest != "" {
			entries, budget := 0, maxRetentionMetadataBytes
			paths, _, e := w.manifestPage(ctx, db, &entries, &budget,
				func(retentionManifest, bool) (bool, error) { return false, nil }, func(retentionManifest, bool) {})
			if e != nil {
				return e
			}
			inventory.observations += entries
			if inventory.observations > fieldValueReclaimEntries {
				return fmt.Errorf("field reclaim manifest observations %d exceed %d: %w", inventory.observations, fieldValueReclaimEntries, ErrQueryBudget)
			}
			for _, path := range paths {
				if e = visit(path); e != nil {
					return e
				}
			}
		}
		return nil
	}
	var expired, retained []retentionManifest
	for path, ref := range inventory.manifests {
		m := retentionManifest{path, ref.bytes}
		if ref.expire != 0 && !ref.retain {
			expired = append(expired, m)
		}
		if ref.retain {
			retained = append(retained, m)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].Path < expired[j].Path })
	sort.Slice(retained, func(i, j int) bool { return retained[i].Path < retained[j].Path })
	for _, m := range expired {
		if err = scan(m, func(path string) error {
			candidates[path] |= inventory.manifests[m.Path].expire
			if len(candidates) > fieldValueReclaimEntries {
				return ErrQueryBudget
			}
			return nil
		}); err != nil {
			return nil, 0, err
		}
	}
	for _, m := range retained {
		if len(candidates) == 0 {
			break
		}
		if err = scan(m, func(path string) error { delete(candidates, path); return nil }); err != nil {
			return nil, 0, err
		}
	}
	// Lists and manifests are immutable and shared just like payloads. Add
	// them only after checking the payload closure. Use the same reference
	// bits so a split can never strand a deferred snapshot without its Avro.
	for path, ref := range inventory.manifests {
		if ref.expire != 0 && !ref.retain {
			candidates[path] = ref.expire
		}
	}
	for i, list := range inventory.lists {
		if i < len(expire) {
			candidates[list] |= uint16(1) << i
		} else {
			delete(candidates, list)
		}
	}
	return fieldValueReclaimBoundCandidates(candidates, len(expire), split)
}

var errReclaimManifestInventoryFull = errors.New("reclaim manifest inventory full")

type reclaimManifestReference struct {
	bytes  int64
	expire uint16
	retain bool
}
type reclaimManifestInventory struct {
	manifests    map[string]reclaimManifestReference
	lists        []string
	observations int
}

func fieldValueReclaimManifestInventory(ctx context.Context, db *sql.DB, base TableSnapshot, metadata retentionMetadata, expire, retain []int64, budget int) (reclaimManifestInventory, error) {
	out := reclaimManifestInventory{manifests: map[string]reclaimManifestReference{}}
	w, err := fieldValueReclaimWalk(base, metadata, expire, retain)
	if err != nil {
		return out, err
	}
	out.lists = w.Lists
	used, exclusive := 0, 0
	for !w.complete() {
		// Once every expired manifest is protected by retained identity, no file
		// can be a deletion candidate, regardless of other retained snapshots.
		if w.ScanCursor >= w.CandidateScans && exclusive == 0 {
			return out, nil
		}
		entries, pageBudget := 0, maxRetentionMetadataBytes
		_, _, err = w.manifestPage(ctx, db, &entries, &pageBudget, func(m retentionManifest, candidate bool) (bool, error) {
			out.observations++
			if out.observations > fieldValueReclaimEntries {
				return false, ErrQueryBudget
			}
			ref, exists := out.manifests[m.Path]
			if exists && ref.bytes != m.Bytes {
				return false, ErrEvidence
			}
			if !exists {
				used += len(m.Path) + 96
				if used > budget {
					return false, errReclaimManifestInventoryFull
				}
				ref.bytes = m.Bytes
			}
			if candidate {
				if ref.expire == 0 && !ref.retain {
					exclusive++
				}
				ref.expire |= uint16(1) << w.ScanCursor
			}
			if !candidate && !ref.retain {
				ref.retain = true
				if ref.expire != 0 {
					exclusive--
				}
			}
			out.manifests[m.Path] = ref
			return true, nil // List proof only; no file inventory is opened here.
		}, func(retentionManifest, bool) {})
		if err != nil {
			return out, fmt.Errorf("field reclaim manifest inventory after %d references: %w", out.observations, err)
		}
	}
	return out, nil
}

// Reuse the exact paged manifest reader. A shared immutable manifest needs one
// complete inspection per phase, not one per snapshot referencing it. Never
// share the candidate-phase cache with the retained phase: the latter must
// subtract paths that the former added. Only completed manifests enter the cache.
func fieldValueReclaimWalk(base TableSnapshot, metadata retentionMetadata, expire, retain []int64) (retentionWalk, error) {
	lists := make(map[int64]string, len(metadata.Snapshots))
	for _, s := range metadata.Snapshots {
		if _, exists := lists[s.ID]; exists || !retentionAvroPath(base.MetadataLocation, s.ManifestList) {
			return retentionWalk{}, ErrEvidence
		}
		lists[s.ID] = s.ManifestList
	}
	w := retentionWalk{Version: 2, Job: CleanupJob{Selection: RetentionSelection{Base: base}}, CandidateScans: len(expire)}
	if len(expire)+len(retain) != len(lists) {
		return retentionWalk{}, ErrEvidence
	}
	for _, ids := range [][]int64{expire, retain} {
		for _, id := range ids {
			list, ok := lists[id]
			if !ok {
				return retentionWalk{}, ErrEvidence
			}
			delete(lists, id)
			cut := base
			cut.SnapshotID = id
			w.Scans = append(w.Scans, cut)
			w.Lists = append(w.Lists, list)
		}
	}
	if !w.validProgress() {
		return retentionWalk{}, ErrEvidence
	}
	return w, nil
}

func fieldValueReclaimStreamSelection(ctx context.Context, db *sql.DB, w retentionWalk, expire, retain []int64, observations int, split bool) ([]string, int, error) {

	type manifestKey struct {
		path      string
		candidate bool
	}
	completed := map[manifestKey]int64{}
	cacheBytes := 0
	var visitManifest func(string) error
	seen := func(m retentionManifest, candidate bool) (bool, error) {
		if err := visitManifest(m.Path); err != nil {
			return false, err
		}
		observations++ // Also bounds empty manifests and repeated list references.
		if observations > fieldValueReclaimEntries {
			return false, ErrQueryBudget
		}
		size, ok := completed[manifestKey{m.Path, candidate}]
		if ok && size != m.Bytes {
			return false, ErrEvidence
		}
		// Splitting needs each expired snapshot's reference bits. On inventory
		// overflow, rescan its manifests rather than losing those references.
		return ok && !(candidate && split), nil
	}
	mark := func(m retentionManifest, candidate bool) {
		// This is only an optimization. A full cache causes an exact rescan,
		// never a larger heap or incomplete deletion proof.
		cost := len(m.Path) + 64
		if cacheBytes+cost <= maxRetentionMetadataBytes {
			completed[manifestKey{m.Path, candidate}] = m.Bytes
			cacheBytes += cost
		}
	}
	return fieldValueReclaimCandidateSelection(expire, retain, func(id int64, visit func(string) error) error {
		if w.complete() || w.Scans[w.ScanCursor].SnapshotID != id {
			return ErrEvidence
		}
		cursor := w.ScanCursor
		visitManifest = visit
		if err := visit(w.Lists[cursor]); err != nil {
			return err
		}
		for w.ScanCursor == cursor {
			// Each page has the existing object/entry bounds. Total observations
			// remain bounded across the entire proof, including cached references.
			entries, bytes := 0, maxRetentionMetadataBytes
			paths, _, err := w.manifestPage(ctx, db, &entries, &bytes, seen, mark)
			if err != nil {
				return err
			}
			observations += entries
			if observations > fieldValueReclaimEntries {
				return ErrQueryBudget
			}
			for _, path := range paths {
				if err := visit(path); err != nil {
					return err
				}
			}
		}
		return nil
	}, split)
}
