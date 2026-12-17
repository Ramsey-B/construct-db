package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
)

// Hash summaries describe every staged record, including tombstones. They only
// establish possible file ownership; exact ID predicates remain in execution.
// The 16-bit summary bounds metadata, not supported data volume: unknown layouts
// or overlapping ranges inside a bucket simply retain the manifest fallback.
func projectionRecordBucket(id string, bits int) int {
	h := sha256.Sum256([]byte(id))
	return int(binary.LittleEndian.Uint16(h[:2])) & ((1 << bits) - 1)
}

func validProjectionDirectory(version string, bits int, identity string) bool {
	switch version {
	case "":
		return bits == 0
	case projectionRangeDirectoryVersion:
		return bits == 0 && identity == projectionDisjointIdentityVersion
	case projectionHashDirectoryVersion:
		return bits > 0 && bits <= 16 && identity == projectionHashIdentityVersion
	default:
		return false
	}
}

// Called under the same publication transaction as coverage and field evidence.
// No per-record control rows, file-name rules, source scans or foreground audits.
// Pick the largest power-of-two bucket contract ALL nonempty units satisfy, then
// prove exact ranges disjoint within each bucket. Files can share a bucket only
// when the indexed predecessor will still have at most one possible owner.
func (a *Admission) sealProjectionHashRanges(ctx context.Context, tx *sql.Tx, root projectionArtifact) (int, error) {
	var bits int
	err := tx.QueryRowContext(ctx, `WITH ranges AS (
 SELECT f.row_count,o.record_id_min lo,o.record_id_max hi,o.identity_range_version iv,
 o.record_hash_and ha,o.record_hash_or ho,o.hash_range_version hv
 FROM lake_admission.projection_artifact_files f
 JOIN lake_admission.projection_artifact_objects o ON o.namespace=f.namespace AND o.location=f.location
 WHERE f.namespace=$1 AND f.root_location=$2
), summary AS (
 SELECT count(*) n,bit_or(ha # ho) variance,
 bool_and(coalesce(iv=$3 AND hv=$4 AND ha BETWEEN 0 AND 65535 AND ho BETWEEN 0 AND 65535 AND (ha & ho)=ha AND
 ((row_count=0 AND lo IS NULL AND hi IS NULL AND ha=0 AND ho=0) OR
 (row_count=1 AND lo IS NOT NULL AND lo<>'' AND lo=hi) OR
 (row_count>1 AND lo IS NOT NULL AND hi IS NOT NULL AND lo<>'' AND lo COLLATE "C"<hi COLLATE "C")),false)) valid
 FROM ranges
)
SELECT CASE WHEN n=$5 AND valid THEN coalesce((SELECT max(i) FROM generate_series(1,16) i WHERE (variance & ((1<<i)-1))=0),0) ELSE 0 END FROM summary`, a.namespace, root.Location, projectionIdentityRangeVersion, projectionHashRangeVersion, root.FileCount).Scan(&bits)
	if err != nil || bits == 0 {
		return 0, err
	}
	mask := (1 << bits) - 1
	var disjoint bool
	err = tx.QueryRowContext(ctx, `WITH ordered AS (
 SELECT o.record_id_min lo,max(o.record_id_max COLLATE "C") OVER (
 PARTITION BY (o.record_hash_and & $3) ORDER BY o.record_id_min COLLATE "C",f.ordinal
 ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) preceding_hi
 FROM lake_admission.projection_artifact_files f
 JOIN lake_admission.projection_artifact_objects o ON o.namespace=f.namespace AND o.location=f.location
 WHERE f.namespace=$1 AND f.root_location=$2 AND f.row_count>0
)
SELECT NOT EXISTS(SELECT 1 FROM ordered WHERE lo COLLATE "C"<=preceding_hi COLLATE "C")`, a.namespace, root.Location, mask).Scan(&disjoint)
	if err != nil || !disjoint {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_files f
SET record_id_min=o.record_id_min,record_id_max=o.record_id_max,record_hash_bucket=(o.record_hash_and & $3)
FROM lake_admission.projection_artifact_objects o
WHERE f.namespace=$1 AND f.root_location=$2 AND o.namespace=f.namespace AND o.location=f.location`, a.namespace, root.Location, mask)
	return bits, err
}
