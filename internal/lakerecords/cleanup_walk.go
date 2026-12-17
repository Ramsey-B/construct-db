package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strconv"
)

// Only immutable snapshot addresses and bounded proof state are checkpointed.
// A walk is not deletion authority. Every address must be scanned before promotion.
type retentionWalk struct {
	Version        int                 `json:",omitempty"`
	Lists          []string            `json:",omitempty"`
	CandidateScans int                 `json:",omitempty"`
	ScanCursor     int                 `json:",omitempty"`
	ManifestAfter  string              `json:",omitempty"`
	Manifest       string              `json:",omitempty"`
	ManifestBytes  int64               `json:",omitempty"`
	EntryAfter     string              `json:",omitempty"`
	Pending        []retentionManifest `json:",omitempty"`
	ListEOF        bool                `json:",omitempty"`
	Job            CleanupJob
	Scans          []TableSnapshot
	Cursor         int
	Candidates     map[string]bool
	Retained       map[string]bool
}

type retentionManifest struct {
	Path  string
	Bytes int64
}

// Derived query projection caches are not serialized identity. The immutable
// metadata address already binds schema/properties, including schema-only edits.
func sameRetentionBase(a, b TableSnapshot) bool {
	return a.TableUUID == b.TableUUID && a.MetadataLocation == b.MetadataLocation && a.SnapshotID == b.SnapshotID
}

func readRetentionMetadata(ctx context.Context, db *sql.DB, s TableSnapshot, budget *int) (retentionMetadata, error) {
	var m retentionMetadata
	var raw []byte
	err := db.QueryRowContext(ctx, `SELECT CASE WHEN octet_length(content) <= ? THEN content ELSE NULL END FROM read_blob(?)`, *budget, s.MetadataLocation).Scan(&raw)
	if err != nil {
		return m, err
	}
	if raw == nil {
		return m, ErrQueryBudget
	}
	raw, err = retentionMetadataJSON(raw, *budget)
	if err != nil {
		return m, err
	}
	*budget -= len(raw)
	if json.Unmarshal(raw, &m) != nil || m.Version != 2 || m.UUID != s.TableUUID {
		return m, ErrEvidence
	}
	seen := map[int64]bool{}
	for _, snap := range m.Snapshots {
		if snap.ID <= 0 || seen[snap.ID] {
			return m, ErrEvidence
		}
		seen[snap.ID] = true
	}
	if !seen[m.Current] || !seen[s.SnapshotID] {
		return m, ErrEvidence
	}
	for _, ref := range m.Refs {
		if !seen[ref.ID] {
			return m, ErrEvidence
		}
	}
	return m, nil
}

func newRetentionWalk(ctx context.Context, db *sql.DB, r RetentionReservation, base TableSnapshot, ids []int64, objects bool) (retentionWalk, error) {
	w := retentionWalk{Job: CleanupJob{Collection: r.Collection, Protected: slices.Clone(r.Protected), RequireObjects: objects,
		Selection: RetentionSelection{Base: base, Generation: r.Generation, ExpireSnapshots: slices.Clone(ids)}}, Candidates: map[string]bool{}, Retained: map[string]bool{}}
	budget := maxRetentionMetadataBytes
	m, err := readRetentionMetadata(ctx, db, base, &budget)
	if err != nil {
		return w, err
	}
	if m.Current != base.SnapshotID {
		return w, ErrEvidence
	}
	known := map[int64]bool{}
	for _, snap := range m.Snapshots {
		known[snap.ID] = true
		s := base
		s.SnapshotID = snap.ID
		w.Scans = append(w.Scans, s)
		if !slices.Contains(ids, snap.ID) {
			w.Job.Selection.RetainedSnapshots = append(w.Job.Selection.RetainedSnapshots, snap.ID)
		}
	}
	for _, id := range ids {
		if !known[id] || id == base.SnapshotID {
			return w, ErrEvidence
		}
	}
	for _, ref := range m.Refs {
		if slices.Contains(ids, ref.ID) {
			return w, ErrConflict
		}
	}
	key := func(s TableSnapshot) string { return s.MetadataLocation + ":" + strconv.FormatInt(s.SnapshotID, 10) }
	seen := map[string]bool{}
	for _, s := range w.Scans {
		seen[key(s)] = true
	}
	for _, s := range r.Protected {
		if s.TableUUID != base.TableUUID || slices.Contains(ids, s.SnapshotID) {
			return w, ErrConflict
		}
		if s.SnapshotID == 0 || seen[key(s)] {
			continue
		}
		if !validSnapshot(s) {
			return w, ErrEvidence
		}
		seen[key(s)] = true
		w.Scans = append(w.Scans, s)
	}
	slices.Sort(w.Job.Selection.RetainedSnapshots)
	// Candidate snapshots first, then every retained snapshot/protected address.
	// The exact anti-join only needs candidate paths, never the full retained set.
	lists := map[int64]string{}
	for _, s := range m.Snapshots {
		lists[s.ID] = s.ManifestList
	}
	var ordered []TableSnapshot
	for _, candidate := range []bool{true, false} {
		for _, s := range w.Scans {
			if (s.MetadataLocation == base.MetadataLocation && slices.Contains(ids, s.SnapshotID)) == candidate {
				ordered = append(ordered, s)
				list := ""
				if s.MetadataLocation == base.MetadataLocation {
					list = lists[s.SnapshotID]
					if !retentionAvroPath(base.MetadataLocation, list) {
						return w, ErrEvidence
					}
				}
				w.Lists = append(w.Lists, list)
				if candidate {
					w.CandidateScans++
				}
			}
		}
	}
	w.Scans = ordered
	w.Version = 2
	w.Candidates = nil
	w.Retained = nil
	return w, nil
}

// One atomic snapshot scan within a bounded turn. Failure must not add partial
// file evidence: the caller may checkpoint earlier successful scans in this turn.
func (w *retentionWalk) advance(ctx context.Context, db *sql.DB, entries, metadata *int) error {
	if w.Cursor < 0 || w.Cursor >= len(w.Scans) {
		return ErrEvidence
	}
	s := w.Scans[w.Cursor]
	if !validSnapshot(s) || s.TableUUID != w.Job.Selection.Base.TableUUID {
		return ErrEvidence
	}
	if s.MetadataLocation != w.Job.Selection.Base.MetadataLocation {
		if _, err := readRetentionMetadata(ctx, db, s, metadata); err != nil {
			return err
		}
	}
	rows, err := db.QueryContext(ctx, `SELECT file_path FROM iceberg_metadata(?,snapshot_from_id:=?) WHERE status!='DELETED' LIMIT ?`, s.MetadataLocation, s.SnapshotID, maxRetentionEntries-*entries+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	files := w.Retained
	if s.MetadataLocation == w.Job.Selection.Base.MetadataLocation && slices.Contains(w.Job.Selection.ExpireSnapshots, s.SnapshotID) {
		files = w.Candidates
	}
	count := 0
	collected := map[string]bool{}
	for rows.Next() {
		var file string
		if err = rows.Scan(&file); err != nil {
			return err
		}
		count++
		if *entries+count > maxRetentionEntries {
			return ErrQueryBudget
		}
		if !retentionPayloadPath(w.Job.Selection.Base.MetadataLocation, file) {
			return ErrEvidence
		}
		collected[file] = true
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for file := range collected {
		files[file] = true
	}
	*entries += count
	w.Cursor++
	return nil
}

func (w retentionWalk) selection() (RetentionSelection, error) {
	if w.Cursor != len(w.Scans) || len(w.Scans) == 0 {
		return RetentionSelection{}, ErrEvidence
	}
	out := w.Job.Selection
	out.CandidateFiles = []string{}
	for file := range w.Candidates {
		if !w.Retained[file] {
			out.CandidateFiles = append(out.CandidateFiles, file)
		}
	}
	for file := range w.Retained {
		out.RetainedPaths = append(out.RetainedPaths, file)
	}
	sort.Strings(out.CandidateFiles)
	sort.Strings(out.RetainedPaths)
	out.RetainedFiles = len(out.RetainedPaths)
	out.Digest = retentionDigest(out, w.Job.Protected)
	return out, nil
}
