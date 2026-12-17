package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	"jsonstorage/internal/queryspec"
)

type projectionFileQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type projectionFileEntry struct {
	ordinal int64
	file    queryspec.ArtifactFile
	fields  *projectionFieldEvidence
}

// Read every reference, including invalid ones: filtering bad owners out would
// turn an identity failure into apparently complete coverage of a smaller set.
// Snapshot IDs intentionally need not match: unchanged units survive snapshots.
func (a *Admission) projectionFilePage(ctx context.Context, q projectionFileQuery, scope string, root projectionArtifact, after int64) ([]projectionFileEntry, error) {
	rows, err := q.QueryContext(ctx, `SELECT f.ordinal,f.unit_id,f.unit_version,f.location,f.row_count,o.field_evidence,
 (o.scope=$4 AND o.table_uuid=$5 AND o.version=$6 AND o.layout_hash=$7
 AND o.unit_id=f.unit_id AND o.unit_id<>'' AND o.unit_version=f.unit_version AND o.unit_version<>''
 AND o.row_count=f.row_count AND o.unit_validation_version=$8
 AND o.state IN ('current','reclaim')) IS TRUE
FROM lake_admission.projection_artifact_files f
LEFT JOIN lake_admission.projection_artifact_objects o ON o.namespace=f.namespace AND o.location=f.location
WHERE f.namespace=$1 AND f.root_location=$2 AND f.ordinal>$3
ORDER BY f.ordinal LIMIT 128`, a.namespace, root.Location, after, scope, root.TableUUID, root.Version, root.LayoutHash, projectionUnitValidationVersion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []projectionFileEntry
	for rows.Next() {
		var e projectionFileEntry
		var count sql.NullInt64
		var valid bool
		var wire []byte
		if err = rows.Scan(&e.ordinal, &e.file.UnitID, &e.file.UnitVersion, &e.file.Location, &count, &wire, &valid); err != nil {
			return nil, err
		}
		if !valid || !count.Valid || count.Int64 < 0 {
			return nil, ErrEvidence
		}
		e.file.RowCount = count.Int64
		e.fields, err = decodeProjectionFields(wire, root.LayoutHash, e.file.RowCount)
		if err != nil {
			return nil, err
		}
		page = append(page, e)
	}
	return page, errors.Join(rows.Err(), rows.Close())
}

// Reconcile the exact, ordered file set under the publication work fence. This
// validates manifest membership, not record-ID uniqueness across source units.
// Working memory is one metadata page; no bucket data is opened here.
func (a *Admission) validateProjectionFileCoverage(ctx context.Context, tx *sql.Tx, scope string, root projectionArtifact) error {
	var files, count int64
	var fields *projectionFieldEvidence
	complete := true
	digest := queryspec.ArtifactFilesSeed(root)
	for {
		page, err := a.projectionFilePage(ctx, tx, scope, root, files)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		for _, e := range page {
			if e.ordinal != files+1 || files >= root.FileCount || e.file.RowCount > math.MaxInt64-count {
				return ErrEvidence
			}
			digest = queryspec.ArtifactFilesPrefix(digest, e.file)
			files++
			count += e.file.RowCount
			if e.fields == nil {
				complete = false
			} else if err := mergeProjectionFields(&fields, e.fields); err != nil {
				return err
			}
		}
	}
	if files != root.FileCount || files > 0 && (count != root.RowCount || digest != root.FilesHash) {
		return ErrEvidence
	}
	var wire any
	if complete && fields != nil {
		if err := fields.validate(root.LayoutHash, root.RowCount); err != nil {
			return err
		}
		b, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		wire = string(b)
	}
	_, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET field_evidence=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, root.Location, wire)
	return err
}
