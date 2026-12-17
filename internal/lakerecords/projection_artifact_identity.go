package lakerecords

import (
	"context"
	"database/sql"
)

const projectionIdentityRangeVersion = "record-id-byte-range-v1"
const projectionDisjointIdentityVersion = "disjoint-unit-id-ranges-v1"
const projectionRangeDirectoryVersion = "published-disjoint-ranges-v1"
const projectionHashRangeVersion = "sha256-le16-common-bits-v1"
const projectionHashDirectoryVersion = "published-hash-ranges-v1"
const projectionHashIdentityVersion = "disjoint-hash-unit-id-ranges-v1"

// Exact extrema of the same validated stage that produces the immutable file.
// Empty strings encode an empty unit only; record IDs themselves are nonempty.
type projectionIdentityRange struct {
	Min, Max        string
	HashAnd, HashOr int
	HashVersion     string
}

func (r projectionIdentityRange) valid(rows int64) bool {
	hashValid := r.HashVersion == "" || r.HashVersion == projectionHashRangeVersion && r.HashAnd >= 0 && r.HashOr >= 0 && r.HashOr <= 65535 && r.HashAnd&r.HashOr == r.HashAnd && (rows != 0 || r.HashAnd == 0 && r.HashOr == 0)
	return hashValid && (rows == 0 && r.Min == "" && r.Max == "" || rows == 1 && r.Min != "" && r.Min == r.Max || rows > 1 && r.Min != "" && r.Min < r.Max)
}

// Called only after exact file coverage validation, under its publication fence.
// Within-unit uniqueness plus disjoint exact ranges proves global uniqueness.
// Overlap is UNKNOWN, not a duplicate or a reason to reject otherwise valid data.
// There is deliberately no record-scan fallback. PostgreSQL sorts file metadata;
// it may spill rather than materializing the collection's IDs in Go or RAM.
func (a *Admission) sealProjectionRecordIdentity(ctx context.Context, tx *sql.Tx, root projectionArtifact) error {
	proof := ""
	directory := ""
	bits := 0
	if root.FileCount > 0 {
		var disjoint bool
		err := tx.QueryRowContext(ctx, `WITH ranges AS (
 SELECT f.ordinal,f.row_count,o.record_id_min AS lo,o.record_id_max AS hi,o.identity_range_version AS version
 FROM lake_admission.projection_artifact_files f
 JOIN lake_admission.projection_artifact_objects o ON o.namespace=f.namespace AND o.location=f.location
 WHERE f.namespace=$1 AND f.root_location=$2
), ordered AS (
 SELECT lo,max(hi COLLATE "C") OVER (ORDER BY lo COLLATE "C",ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS preceding_hi
 FROM ranges WHERE row_count>0
)
SELECT (SELECT count(*) FROM ranges)=$4 AND NOT EXISTS (
 SELECT 1 FROM ranges WHERE version<>$3
 OR (row_count=0 AND (lo IS NOT NULL OR hi IS NOT NULL))
 OR (row_count>0 AND (lo IS NULL OR hi IS NULL OR lo='' OR hi='' OR lo COLLATE "C">hi COLLATE "C" OR (row_count=1 AND lo<>hi) OR (row_count>1 AND lo=hi)))
) AND NOT EXISTS (SELECT 1 FROM ordered WHERE lo COLLATE "C"<=preceding_hi COLLATE "C")`, a.namespace, root.Location, projectionIdentityRangeVersion, root.FileCount).Scan(&disjoint)
		if err != nil {
			return err
		}
		if disjoint {
			proof = projectionDisjointIdentityVersion
			// Copy only validated extrema, in the same publication transaction.
			// Root-local indexing avoids scanning historical/other roots on reads.
			if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_files f
SET record_id_min=o.record_id_min,record_id_max=o.record_id_max
FROM lake_admission.projection_artifact_objects o
WHERE f.namespace=$1 AND f.root_location=$2 AND o.namespace=f.namespace AND o.location=f.location`, a.namespace, root.Location); err != nil {
				return err
			}
			directory = projectionRangeDirectoryVersion
		}
	}
	if proof == "" && root.FileCount > 0 {
		var err error
		bits, err = a.sealProjectionHashRanges(ctx, tx, root)
		if err != nil {
			return err
		}
		if bits > 0 {
			proof, directory = projectionHashIdentityVersion, projectionHashDirectoryVersion
		}
	}
	if proof == "" && root.FileCount > 0 {
		var inherited bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.record_identity_sources s JOIN lake_admission.projection_artifact_objects o ON o.namespace=s.namespace AND o.scope=s.scope WHERE o.namespace=$1 AND o.location=$2 AND s.table_uuid=$3 AND s.snapshot_id=$4 AND s.version=$5)`, a.namespace, root.Location, root.TableUUID, root.SnapshotID, mutationIdentityVersion).Scan(&inherited)
		if err != nil {
			return err
		}
		if inherited {
			proof = mutationIdentityVersion
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET record_identity_validation=$3,range_directory_version=$4,range_directory_bits=$5 WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, proof, directory, bits)
	return err
}
