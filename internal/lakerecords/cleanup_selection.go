package lakerecords

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
)

// This is a dry-run selection, NOT a deletion capability. The selected snapshots
// still exist in catalog metadata. No executor may delete these files until an
// expiration commit and late/in-flight DELETE fencing have been qualified.
type RetentionSelection struct {
	Reachability      string `json:",omitempty"` // Empty: legacy materialized closure; manifest-pages-v1: exact candidate anti-join.
	Base              TableSnapshot
	Generation        int64
	ExpireSnapshots   []int64
	CandidateFiles    []string
	RetainedFiles     int // -1 for candidate-only proofs: retained count is not materialized, NOT zero.
	RetainedPaths     []string
	RetainedSnapshots []int64
	Digest            string
	Rotation          *metadataRotation `json:",omitempty"`
}

// Only an automatic, full snapshot graph proof can include Avro files.
// Legacy and operator-selected jobs keep their payload-only contract.
const manifestGraphProof = "manifest-graph-v2"

func validReachability(s RetentionSelection) bool {
	if s.Rotation != nil && (s.Reachability != manifestGraphProof || !s.validRotation()) {
		return false
	}
	if s.Reachability == "" {
		return s.RetainedFiles >= 0
	}
	return (s.Reachability == "manifest-pages-v1" || s.Reachability == manifestGraphProof) && s.RetainedFiles == -1 && len(s.RetainedPaths) == 0
}

const maxRetentionSnapshots = 64
const maxRetentionEntries = 8192
const maxRetentionMetadataBytes = 8 << 20

type retentionMetadata struct {
	Properties map[string]string      `json:"properties"`
	History    []metadataHistoryEntry `json:"metadata-log"`
	Version    int                    `json:"format-version"`
	UUID       string                 `json:"table-uuid"`
	Current    int64                  `json:"current-snapshot-id"`
	Snapshots  []struct {
		ID           int64  `json:"snapshot-id"`
		ManifestList string `json:"manifest-list"`
		Sequence     int64  `json:"sequence-number"`
	} `json:"snapshots"`
	Refs map[string]struct {
		ID int64 `json:"snapshot-id"`
	} `json:"refs"`
}

// beginRetentionInspection holds the same collection-first order as reservation
// release. Its durable use prevents another controller releasing the reservation
// while metadata is being read. No control transaction spans engine/bucket IO.
func (a *Admission) beginRetentionInspection(ctx context.Context, r RetentionReservation) (string, error) {
	if r.namespace != a.namespace || !r.ProtectMutations || r.Generation <= 0 || r.Collection.Validate() != nil {
		return "", ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	generation, err := a.lockMutationRetention(ctx, tx, r.Collection)
	if err != nil {
		return "", err
	}
	if !generation.Valid || generation.Int64 != r.Generation {
		return "", ErrConflict
	}
	wire, _ := json.Marshal(r.Protected)
	var matches bool
	err = tx.QueryRowContext(ctx, `SELECT reserved AND protect_mutations AND generation=$3 AND protected=$4::jsonb FROM lake_admission.query_scopes WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(r.Collection), r.Generation, string(wire)).Scan(&matches)
	if err != nil || !matches {
		return "", errors.Join(ErrConflict, err)
	}
	token, err := a.registerMutationUse(ctx, tx, scopeKey(r.Collection), "maintenance", r.Generation)
	if err != nil {
		return "", err
	}
	return token, tx.Commit()
}

// PlanRetention freezes a deterministic bounded file selection from CURRENT
// catalog metadata plus every protected cut, including older metadata locations.
// It reads metadata/manifests only, never raw records or a bucket listing. Every
// retained snapshot and named ref is covered; budget/IO/identity failures return
// no partial plan. Limits bound returned entries, metadata bytes and runtime;
// they do not claim a strict bound on the engine's internal manifest IO.
func (a *Admission) PlanRetention(ctx context.Context, r RetentionReservation, load LoadTableSnapshot, expire []int64) (out RetentionSelection, result error) {
	if load == nil || len(expire) == 0 || len(expire) > 16 {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	token, err := a.beginRetentionInspection(ctx, r)
	defer func() {
		result = errors.Join(result, a.finishMutationUse(scopeKey(r.Collection), token))
		if result != nil {
			out = RetentionSelection{}
		}
	}()
	if err != nil {
		return out, err
	}
	name, err := tableName(r.Collection)
	if err != nil {
		return out, err
	}
	base, err := load(ctx, name)
	if err != nil || !validSnapshot(base) || base.SnapshotID <= 0 {
		return out, errors.Join(ErrEvidence, err)
	}
	db, err := a.store.open(ctx)
	if err != nil {
		return out, err
	}
	defer func() { result = errors.Join(result, db.Close()) }()
	metadataBytes := 0
	readMetadata := func(s TableSnapshot) (retentionMetadata, error) {
		var m retentionMetadata
		var raw []byte
		err := db.QueryRowContext(ctx, `SELECT CASE WHEN octet_length(content) <= ? THEN content ELSE NULL END FROM read_blob(?)`, maxRetentionMetadataBytes-metadataBytes, s.MetadataLocation).Scan(&raw)
		if err != nil {
			return m, err
		}
		if raw == nil {
			return m, ErrQueryBudget
		}
		decoded, err := retentionMetadataJSON(raw, maxRetentionMetadataBytes-metadataBytes)
		if err != nil {
			return m, err
		}
		metadataBytes += len(decoded)
		if json.Unmarshal(decoded, &m) != nil || m.Version != 2 || m.UUID != base.TableUUID || len(m.Snapshots) > maxRetentionSnapshots {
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
	m, err := readMetadata(base)
	if err != nil {
		return out, err
	}
	if m.Current != base.SnapshotID {
		return out, ErrEvidence
	}
	drop := map[int64]bool{}
	known := map[int64]bool{}
	for _, s := range m.Snapshots {
		known[s.ID] = true
	}
	for _, id := range expire {
		if !known[id] || id == base.SnapshotID || drop[id] {
			return out, ErrEvidence
		}
		drop[id] = true
	}
	for _, ref := range m.Refs {
		if drop[ref.ID] {
			return out, ErrConflict
		}
	}
	for _, s := range r.Protected {
		if s.TableUUID != base.TableUUID || drop[s.SnapshotID] {
			return out, ErrConflict
		}
	}
	retained, candidates := map[string]bool{}, map[string]bool{}
	entries, scans := 0, 0
	scan := func(s TableSnapshot, files map[string]bool) error {
		scans++
		if scans > maxRetentionSnapshots {
			return ErrQueryBudget
		}
		rows, e := db.QueryContext(ctx, `SELECT file_path FROM iceberg_metadata(?,snapshot_from_id:=?) WHERE status!='DELETED' LIMIT ?`, s.MetadataLocation, s.SnapshotID, maxRetentionEntries-entries+1)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var file string
			if e = rows.Scan(&file); e != nil {
				return e
			}
			entries++
			if entries > maxRetentionEntries {
				return ErrQueryBudget
			}
			if !retentionPayloadPath(base.MetadataLocation, file) {
				return ErrEvidence
			}
			files[file] = true
		}
		return rows.Err()
	}
	for _, snapshot := range m.Snapshots {
		s := TableSnapshot{TableUUID: base.TableUUID, MetadataLocation: base.MetadataLocation, SnapshotID: snapshot.ID}
		files := retained
		if drop[snapshot.ID] {
			files = candidates
		}
		if err = scan(s, files); err != nil {
			return out, err
		}
	}
	seenPins := map[string]bool{}
	for _, s := range r.Protected {
		if s.SnapshotID == 0 {
			continue
		}
		key := s.MetadataLocation + ":" + strconv.FormatInt(s.SnapshotID, 10)
		if seenPins[key] || s.MetadataLocation == base.MetadataLocation && known[s.SnapshotID] {
			continue
		}
		seenPins[key] = true
		if !validSnapshot(s) {
			return out, ErrEvidence
		}
		if _, err = readMetadata(s); err != nil {
			return out, err
		}
		if err = scan(s, retained); err != nil {
			return out, err
		}
	}
	current, err := load(ctx, name)
	if err != nil || current.TableUUID != base.TableUUID || current.MetadataLocation != base.MetadataLocation || current.SnapshotID != base.SnapshotID {
		return out, errors.Join(ErrConflict, err)
	}
	out = RetentionSelection{Base: base, Generation: r.Generation, ExpireSnapshots: append([]int64(nil), expire...), CandidateFiles: []string{}, RetainedFiles: len(retained)}
	for _, snapshot := range m.Snapshots {
		if !drop[snapshot.ID] {
			out.RetainedSnapshots = append(out.RetainedSnapshots, snapshot.ID)
		}
	}
	sort.Slice(out.RetainedSnapshots, func(i, j int) bool { return out.RetainedSnapshots[i] < out.RetainedSnapshots[j] })
	for file := range candidates {
		if !retained[file] {
			out.CandidateFiles = append(out.CandidateFiles, file)
		}
	}
	sort.Slice(out.ExpireSnapshots, func(i, j int) bool { return out.ExpireSnapshots[i] < out.ExpireSnapshots[j] })
	sort.Strings(out.CandidateFiles)
	for file := range retained {
		out.RetainedPaths = append(out.RetainedPaths, file)
	}
	sort.Strings(out.RetainedPaths)
	out.Digest = retentionDigest(out, r.Protected)
	return out, nil
}

func retentionDigest(out RetentionSelection, protected []TableSnapshot) string {
	out.Digest = ""
	wire, _ := json.Marshal(struct {
		Selection RetentionSelection
		Protected []TableSnapshot
	}{out, protected})
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:])
}

func retentionMetadataJSON(raw []byte, limit int) ([]byte, error) {
	if limit <= 0 || len(raw) > limit {
		return nil, ErrQueryBudget
	}
	if len(raw) < 2 || raw[0] != 0x1f || raw[1] != 0x8b {
		return raw, nil
	}
	r, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	out, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	err = errors.Join(err, r.Close())
	if len(out) > limit {
		return nil, ErrQueryBudget
	}
	return out, err
}

func retentionPayloadPath(metadata, file string) bool {
	m, e := url.Parse(metadata)
	if e != nil {
		return false
	}
	f, e := url.Parse(file)
	if e != nil {
		return false
	}
	for _, u := range []*url.URL{m, f} {
		if u.Scheme != "s3" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || path.Clean(u.Path) != u.Path || strings.ContainsAny(u.Path, "\\\x00\r\n") {
			return false
		}
	}
	if m.String() != metadata || f.String() != file {
		return false
	}
	i := strings.LastIndex(m.Path, "/metadata/")
	return i > 0 && f.Host == m.Host && strings.HasPrefix(f.Path, m.Path[:i]+"/data/") && strings.HasSuffix(f.Path, ".parquet") && len(file) <= 4096
}
