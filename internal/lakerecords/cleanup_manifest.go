package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"path"
	"strings"
)

const retentionManifestPageEntries = 1024
const retentionManifestPageBytes = 256 << 10

func retentionAvroPath(metadata, file string) bool {
	return retentionSibling(metadata, file, ".avro")
}
func retentionSibling(metadata, file, suffix string) bool {
	m, e := url.Parse(metadata)
	if e != nil {
		return false
	}
	f, e := url.Parse(file)
	if e != nil {
		return false
	}
	return m.Scheme == "s3" && f.Scheme == "s3" && m.Host != "" && m.Host == f.Host && f.User == nil && f.RawQuery == "" && !f.ForceQuery && f.Fragment == "" && f.RawPath == "" && f.String() == file && path.Clean(f.Path) == f.Path && path.Dir(f.Path) == path.Dir(m.Path) && strings.HasSuffix(f.Path, suffix) && len(file) <= 4096 && !strings.ContainsAny(f.Path, "\\\x00\r\n*?[]")
}

func (w retentionWalk) complete() bool {
	if w.Version == 2 {
		return w.ScanCursor == len(w.Scans)
	}
	return w.Cursor == len(w.Scans)
}

func (w retentionWalk) validProgress() bool {
	if len(w.Scans) == 0 || w.Cursor < 0 {
		return false
	}
	if w.Version == 0 {
		return w.Cursor <= len(w.Scans) && w.Candidates != nil && w.Retained != nil
	}
	if w.Version != 2 || len(w.Lists) != len(w.Scans) || w.CandidateScans <= 0 || w.CandidateScans >= len(w.Scans) || w.ScanCursor < 0 || w.ScanCursor > len(w.Scans) || w.Candidates != nil || w.Retained != nil {
		return false
	}
	base := w.Job.Selection.Base
	if !validSnapshot(base) || len(w.Pending) > 128 {
		return false
	}
	if w.Manifest != "" && (!retentionAvroPath(base.MetadataLocation, w.Manifest) || w.ManifestBytes <= 0 || w.Manifest <= w.ManifestAfter) {
		return false
	}
	if w.Manifest == "" && (w.ManifestBytes != 0 || w.EntryAfter != "") || w.EntryAfter != "" && !retentionPayloadPath(base.MetadataLocation, w.EntryAfter) {
		return false
	}
	if w.complete() && (len(w.Pending) != 0 || w.Manifest != "" || w.ListEOF || w.ManifestAfter != "") {
		return false
	}
	last := max(w.Manifest, w.ManifestAfter)
	for _, m := range w.Pending {
		if !retentionAvroPath(base.MetadataLocation, m.Path) || m.Bytes <= 0 || m.Path <= last {
			return false
		}
		last = m.Path
	}
	return w.ManifestAfter == "" || retentionAvroPath(base.MetadataLocation, w.ManifestAfter)
}

// Manifest-level keyset pages, not a LIMIT over the entire snapshot. Only one
// referenced manifest is opened for entry work. The pinned Avro reader still
// scans that manifest for keyset selection; this is NOT Avro block/range paging.
// A single >8 MiB manifest/list remains a separate explicit budget boundary.
// Returned paths are applied to the candidate index with the cursor transaction.
func (w *retentionWalk) manifestPage(ctx context.Context, db *sql.DB, entries, metadata *int, seen func(retentionManifest, bool) (bool, error), mark func(retentionManifest, bool)) (paths []string, candidate bool, result error) {
	if !w.validProgress() || w.complete() {
		return nil, false, ErrEvidence
	}
	s := w.Scans[w.ScanCursor]
	if !validSnapshot(s) || s.TableUUID != w.Job.Selection.Base.TableUUID {
		return nil, false, ErrEvidence
	}
	candidate = w.ScanCursor < w.CandidateScans
	if w.Lists[w.ScanCursor] == "" {
		m, e := readRetentionMetadata(ctx, db, s, metadata)
		if e != nil {
			return nil, false, e
		}
		for _, v := range m.Snapshots {
			if v.ID == s.SnapshotID {
				w.Lists[w.ScanCursor] = v.ManifestList
			}
		}
	}
	list := w.Lists[w.ScanCursor]
	if !retentionAvroPath(w.Job.Selection.Base.MetadataLocation, list) {
		return nil, false, ErrEvidence
	}
	for skipped := 0; w.Manifest == ""; skipped++ {
		if skipped == 1024 {
			w.Cursor++
			return nil, candidate, nil
		}
		if len(w.Pending) == 0 && !w.ListEOF {
			// Bound the immutable list before asking the Avro reader to enumerate it.
			var size int64
			if e := db.QueryRowContext(ctx, `SELECT size FROM read_blob(?)`, list).Scan(&size); e != nil {
				return nil, false, e
			}
			if size <= 0 || size > int64(*metadata) {
				return nil, false, ErrQueryBudget
			}
			*metadata -= int(size)
			pending, e := readRetentionManifestList(ctx, db, w.Job.Selection.Base.MetadataLocation, list, w.ManifestAfter, size, s.TableUUID)
			if e != nil {
				return nil, false, e
			}
			w.ListEOF = len(pending) <= 128
			if len(pending) > 128 {
				pending = pending[:128]
			}
			w.Pending = pending
		}
		if len(w.Pending) == 0 && w.ListEOF {
			w.ScanCursor++
			w.ManifestAfter = ""
			w.ListEOF = false
			w.Cursor++
			return nil, candidate, nil
		}
		next := w.Pending[0]
		done, e := seen(next, candidate)
		if e != nil {
			return nil, false, e
		}
		w.Pending = w.Pending[1:]
		if done {
			w.ManifestAfter = next.Path
			continue
		}
		w.Manifest = next.Path
		w.ManifestBytes = next.Bytes
		w.EntryAfter = ""
	}
	if w.ManifestBytes > int64(*metadata) {
		return nil, false, ErrQueryBudget
	}
	var actualSize int64
	if e := db.QueryRowContext(ctx, `SELECT size FROM read_blob(?)`, w.Manifest).Scan(&actualSize); e != nil {
		return nil, false, e
	}
	if actualSize != w.ManifestBytes {
		return nil, false, ErrEvidence
	}
	*metadata -= int(w.ManifestBytes)
	limit := min(retentionManifestPageEntries, maxRetentionEntries-*entries)
	if limit <= 0 {
		return nil, false, ErrQueryBudget
	}
	// Grouping duplicates is exact for reachability: any non-deleted reference
	// keeps the path live. Invalid/NULL status and content must not be filtered away.
	rows, e := db.QueryContext(ctx, `SELECT data_file.file_path,
 bool_or(status IS NULL OR status NOT IN (0,1,2) OR data_file.content IS NULL OR data_file.content NOT IN (0,1,2)),
 bool_or(status IN (0,1)) FROM read_avro(?)
 WHERE data_file.file_path IS NULL OR data_file.file_path>?
 GROUP BY data_file.file_path ORDER BY data_file.file_path NULLS FIRST LIMIT ?`, w.Manifest, w.EntryAfter, limit+1)
	if e != nil {
		return nil, false, e
	}
	defer rows.Close()
	count, bytes := 0, 0
	last := w.EntryAfter
	more := false
	for rows.Next() {
		var file string
		var invalid, live bool
		if e = rows.Scan(&file, &invalid, &live); e != nil {
			return nil, false, e
		}
		if invalid || !retentionPayloadPath(w.Job.Selection.Base.MetadataLocation, file) || file <= last {
			return nil, false, ErrEvidence
		}
		if count == limit || bytes+len(file) > retentionManifestPageBytes {
			more = true
			break
		}
		count++
		bytes += len(file)
		last = file
		if live {
			paths = append(paths, file)
		}
	}
	if e = errors.Join(rows.Err(), rows.Close()); e != nil {
		return nil, false, e
	}
	if more && count == 0 {
		return nil, false, ErrQueryBudget
	}
	*entries += count
	w.EntryAfter = last
	if !more {
		mark(retentionManifest{w.Manifest, w.ManifestBytes}, candidate)
		w.ManifestAfter = w.Manifest
		w.Manifest = ""
		w.ManifestBytes = 0
		w.EntryAfter = ""
	}
	w.Cursor++
	return paths, candidate, nil
}

func readRetentionManifestList(ctx context.Context, db *sql.DB, metadata, list, after string, size int64, uuid string) ([]retentionManifest, error) {
	key := retentionListCacheKey{UUID: uuid, Path: list, After: after, Size: size}
	cache, _ := ctx.Value(retentionListCacheContextKey{}).(*retentionListCache)
	if value, ok := cache.get(key); ok {
		return value, nil
	}
	rows, e := db.QueryContext(ctx, `SELECT manifest_path,manifest_length,content FROM read_avro(?) WHERE manifest_path IS NULL OR manifest_path>? ORDER BY manifest_path NULLS FIRST LIMIT 129`, list, after)
	if e != nil {
		return nil, e
	}
	var pending []retentionManifest
	last := after
	for rows.Next() {
		var file string
		var length, content int64
		if e = rows.Scan(&file, &length, &content); e != nil {
			rows.Close()
			return nil, e
		}
		if !retentionAvroPath(metadata, file) || file <= last || length <= 0 || (content != 0 && content != 1) {
			rows.Close()
			return nil, ErrEvidence
		}
		last = file
		pending = append(pending, retentionManifest{file, length})
	}
	if e = errors.Join(rows.Err(), rows.Close()); e != nil {
		return nil, e
	}
	cache.put(key, pending)
	return pending, nil
}
