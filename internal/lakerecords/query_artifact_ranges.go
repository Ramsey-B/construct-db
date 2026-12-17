package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"jsonstorage/internal/queryspec"
)

// One predecessor seek per selected ID. Disjoint byte-ordered ranges are proven
// at publication, never inferred from names, hashes or query-time sampling.
// Keeping the upper-bound test OUTSIDE the seek also bounds work for gap IDs.
const selectedProjectionFilesSQL = `SELECT DISTINCT candidate.location,candidate.record_id_min,candidate.record_id_max,ids.id
FROM unnest($3::text[]) AS ids(id)
CROSS JOIN LATERAL (
 SELECT location,record_id_min,record_id_max FROM lake_admission.projection_artifact_files
 WHERE namespace=$1 AND root_location=$2 AND record_id_min IS NOT NULL
 AND record_id_min COLLATE "C"<=ids.id COLLATE "C"
 ORDER BY record_id_min COLLATE "C" DESC LIMIT 1
) candidate WHERE ids.id COLLATE "C"<=candidate.record_id_max COLLATE "C"`

const selectedHashProjectionFilesSQL = `SELECT DISTINCT candidate.location,candidate.record_id_min,candidate.record_id_max,ids.id
FROM unnest($3::text[],$4::int[]) AS ids(id,bucket)
CROSS JOIN LATERAL (
 SELECT location,record_id_min,record_id_max FROM lake_admission.projection_artifact_files
 WHERE namespace=$1 AND root_location=$2 AND record_hash_bucket=ids.bucket AND record_id_min IS NOT NULL
 AND record_id_min COLLATE "C"<=ids.id COLLATE "C"
 ORDER BY record_id_min COLLATE "C" DESC LIMIT 1
) candidate WHERE ids.id COLLATE "C"<=candidate.record_id_max COLLATE "C"`

// Caller holds a protected execution use and has rebound the selection to this
// query/source. The directory belongs to that exact immutable root (including
// retained history), not the latest collection. Ranges may be globally disjoint
// or disjoint within sealed hash buckets. Unproven overlap/legacy roots keep the
// manifest path. At most MaxSelectionRecords paths return to Go.
// Keep the exact ID-to-file association. Flattening it to a list of files makes
// every selected ID visit every file's similarly ordered row groups.
type projectionFileSelection struct {
	location string
	ids      []string
}

func (a *Admission) selectedProjectionFileGroups(ctx context.Context, s TableSnapshot, tenant, collection string, ids []string) ([]projectionFileSelection, bool, error) {
	if a == nil || ids == nil || !s.rangeDirectory || !s.publishedFor(tenant, collection) {
		return nil, false, nil
	}
	if len(ids) > queryspec.MaxSelectionRecords || s.rangeDirectoryBits < 0 || s.rangeDirectoryBits > 16 {
		return nil, false, ErrEvidence
	}
	n := 0
	for _, id := range ids {
		n += len(id)
		if id == "" || n > queryspec.MaxSelectionBytes {
			return nil, false, ErrEvidence
		}
	}
	root := s.projectionArtifact
	statement := selectedProjectionFilesSQL
	args := []any{a.namespace, root.Location, ids}
	if s.rangeDirectoryBits > 0 {
		buckets := make([]int, len(ids))
		for i, id := range ids {
			buckets[i] = projectionRecordBucket(id, s.rangeDirectoryBits)
		}
		statement = selectedHashProjectionFilesSQL
		args = append(args, buckets)
	}
	rows, err := a.control.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, false, err
	}
	groups := map[string][]string{}
	seen := map[string]bool{}
	for rows.Next() {
		var path, low, high, id string
		if err := rows.Scan(&path, &low, &high, &id); err != nil {
			rows.Close()
			return nil, false, err
		}
		if low == "" || low > high || id < low || id > high || seen[id] || path == "" || len(path) > 8192 || path == root.Location || len(seen) >= len(ids) {
			rows.Close()
			return nil, false, ErrEvidence
		}
		seen[id] = true
		groups[path] = append(groups[path], id)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, false, err
	}
	if len(groups) == 0 {
		// Parquet needs one real file to bind its schema even for an empty
		// selection/gap. The original ID predicate still yields zero rows.
		var path string
		if err := a.control.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 AND ordinal=1`, a.namespace, root.Location).Scan(&path); err != nil || path == "" || len(path) > 8192 || path == root.Location {
			return nil, false, errors.Join(ErrEvidence, err)
		}
		groups[path] = []string{}
	}
	var out []projectionFileSelection
	for path, ids := range groups {
		sort.Strings(ids)
		out = append(out, projectionFileSelection{location: path, ids: ids})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].location < out[j].location })
	return out, true, nil
}

func (a *Admission) prepareSelectedArtifactFiles(ctx context.Context, db *sql.DB, s TableSnapshot, tenant, collection string, ids []string, owner *querySQL) (string, []projectionFileSelection, bool, error) {
	groups, ok, err := a.selectedProjectionFileGroups(ctx, s, tenant, collection, ids)
	if err != nil || !ok {
		return "", nil, ok, err
	}
	var paths []string
	for _, group := range groups {
		paths = append(paths, group.location)
	}
	name := fmt.Sprintf("lake_selected_files_%d", queryStageSequence.Add(1))
	owner.stagedVariables = append(owner.stagedVariables, name)
	_, err = db.ExecContext(ctx, "SET VARIABLE "+name+" = ?::VARCHAR[]", paths)
	return name, groups, true, err
}
