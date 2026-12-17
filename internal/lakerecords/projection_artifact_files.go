package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

const projectionFilePageSize = 128

// Attach consecutive unchanged units in one transaction. Stop at the first
// changed unit so an interrupted build still has one sealed prefix and at most
// one unfinished reservation. The query-scope lock protects reused owners
// until the new root has linked them.
func (a *Admission) reuseProjectionPrefix(ctx context.Context, w projectionArtifactWork, root projectionArtifact, first int, page []schemaFile) (int, error) {
	if first < 1 || len(page) == 0 || len(page) > projectionFilePageSize {
		return 0, ErrEvidence
	}
	type candidate struct {
		Ordinal int    `json:"ordinal"`
		ID      string `json:"unit_id"`
		Version string `json:"unit_version"`
		MaxRows int64  `json:"max_rows"`
	}
	input := make([]candidate, len(page))
	for i, file := range page {
		input[i] = candidate{first + i, file.Unit.ID, file.Unit.Version, file.Unit.MaxRecords}
	}
	wire, err := json.Marshal(input)
	if err != nil {
		return 0, err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err = a.lockProjectionWork(ctx, tx, w); err != nil {
		return 0, err
	}
	if _, _, err = a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return 0, err
	}
	if err = a.lockProjectionFileRoot(ctx, tx, w, root.Location); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifact_files
WHERE namespace=$1 AND root_location=$2 AND ordinal=$3 AND row_count IS NULL`, a.namespace, root.Location, first); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `WITH units AS MATERIALIZED (
 SELECT p.ordinal,p.unit_id,p.unit_version,owner.location,owner.row_count
 FROM jsonb_to_recordset($9::jsonb) AS p(ordinal BIGINT,unit_id TEXT,unit_version TEXT,max_rows BIGINT)
 LEFT JOIN LATERAL (
  SELECT o.location,o.row_count FROM lake_admission.projection_artifact_objects o
  WHERE o.namespace=$1 AND o.scope=$3 AND o.table_uuid=$4 AND o.version=$5 AND o.layout_hash=$6
  AND o.unit_id=p.unit_id AND o.unit_version=p.unit_version AND o.unit_validation_version=$7
  AND o.physical_layout_version=$8 AND o.row_count<=p.max_rows AND o.state IN ('current','reclaim')
  ORDER BY o.location LIMIT 1
 ) owner ON true
), gap AS (SELECT min(ordinal) AS ordinal FROM units WHERE location IS NULL)
INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count)
SELECT $1,$2,u.ordinal,u.unit_id,u.unit_version,u.location,u.row_count FROM units u CROSS JOIN gap
WHERE gap.ordinal IS NULL OR u.ordinal<gap.ordinal ORDER BY u.ordinal`,
		a.namespace, root.Location, w.Scope, root.TableUUID, root.Version, root.LayoutHash,
		projectionUnitValidationVersion, projectionPhysicalLayoutVersion, string(wire))
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	if err != nil || n < 0 || n > int64(len(page)) {
		return 0, errors.Join(ErrEvidence, err)
	}
	return int(n), tx.Commit()
}

// A short control transaction reserves a reusable immutable output or registers
// a fresh key BEFORE bucket IO. A deleting object can never be resurrected.
// Root references share the existing ownership/pin/reclamation lifecycle.
func (a *Admission) reserveProjectionFile(ctx context.Context, w projectionArtifactWork, root projectionArtifact, snapshot TableSnapshot, unit schemacatalog.SourceUnit, ordinal int64) (file queryspec.ArtifactFile, reused bool, resultErr error) {
	file.UnitID, file.UnitVersion = unit.ID, unit.Version
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return file, false, err
	}
	defer tx.Rollback()
	if err = a.lockProjectionWork(ctx, tx, w); err != nil {
		return file, false, err
	}
	// Reuse and reclamation share the scope lock. A child-row lock alone is
	// insufficient: a waiting reclaim SELECT could retain a pre-reference
	// statement snapshot and incorrectly claim the newly shared file.
	if _, _, err = a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return file, false, err
	}
	if err = a.lockProjectionFileRoot(ctx, tx, w, root.Location); err != nil {
		return file, false, err
	}
	// A resumed turn may have left one unsealed final reservation. Its output
	// is never reused; unlink it before reserving a fresh immutable key.
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 AND ordinal=$3 AND row_count IS NULL`, a.namespace, root.Location, ordinal); err != nil {
		return file, false, err
	}
	err = tx.QueryRowContext(ctx, `SELECT location,row_count FROM lake_admission.projection_artifact_objects
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND version=$4 AND layout_hash=$5 AND unit_id=$6 AND unit_version=$7
AND unit_validation_version=$8 AND physical_layout_version=$9 AND row_count<=$10 AND state IN ('current','reclaim') ORDER BY location LIMIT 1 FOR UPDATE`,
		a.namespace, w.Scope, root.TableUUID, root.Version, root.LayoutHash, unit.ID, unit.Version, projectionUnitValidationVersion, projectionPhysicalLayoutVersion, unit.MaxRecords).Scan(&file.Location, &file.RowCount)
	if err == nil {
		reused = true
	} else if errors.Is(err, sql.ErrNoRows) {
		file.Location, err = artifactLocation(snapshot, root.LayoutHash)
		if err == nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,'building',$9,$10)`, a.namespace, w.Scope, file.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash, w.Attempt, unit.ID, unit.Version)
		}
	}
	if err != nil {
		return file, false, err
	}
	var rows any
	if reused {
		rows = file.RowCount
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count) VALUES($1,$2,$3,$4,$5,$6,$7)`, a.namespace, root.Location, ordinal, unit.ID, unit.Version, file.Location, rows)
	if err != nil {
		return file, false, err
	}
	return file, reused, tx.Commit()
}

func (a *Admission) lockProjectionFileWork(ctx context.Context, tx *sql.Tx, w projectionArtifactWork, root string) error {
	if err := a.lockProjectionWork(ctx, tx, w); err != nil {
		return err
	}
	return a.lockProjectionFileRoot(ctx, tx, w, root)
}

func (a *Admission) lockProjectionWork(ctx context.Context, tx *sql.Tx, w projectionArtifactWork) error {
	if err := a.lockProjectionCollection(ctx, tx, w.Scope); err != nil {
		return err
	}
	var attempt int64
	err := tx.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND scope=$2 AND lease_until>clock_timestamp() FOR UPDATE`, a.namespace, w.Scope).Scan(&attempt)
	if err != nil || attempt != w.Attempt {
		return errors.Join(ErrConflict, err)
	}
	return nil
}

func (a *Admission) lockProjectionFileRoot(ctx context.Context, tx *sql.Tx, w projectionArtifactWork, root string) error {
	var found string
	err := tx.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND scope=$2 AND location=$3 AND work_attempt=$4 AND state='building' AND unit_id='' FOR UPDATE`, a.namespace, w.Scope, root, w.Attempt).Scan(&found)
	if err != nil {
		return errors.Join(ErrConflict, err)
	}
	return nil
}

func (a *Admission) sealProjectionFile(ctx context.Context, w projectionArtifactWork, root string, file queryspec.ArtifactFile, fields *projectionFieldEvidence, identity ...projectionIdentityRange) error {
	if file.RowCount < 0 || len(identity) > 1 || len(identity) == 1 && !identity[0].valid(file.RowCount) {
		return ErrEvidence
	}
	var lower, upper any
	rangeVersion := ""
	var hashAnd, hashOr any
	hashVersion := ""
	if len(identity) == 1 {
		rangeVersion = projectionIdentityRangeVersion
		if file.RowCount > 0 {
			lower, upper = identity[0].Min, identity[0].Max
		}
		hashVersion = identity[0].HashVersion
		if hashVersion != "" {
			hashAnd, hashOr = identity[0].HashAnd, identity[0].HashOr
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.lockProjectionFileWork(ctx, tx, w, root); err != nil {
		return err
	}
	var wire any
	if fields != nil {
		var layout string
		if err = tx.QueryRowContext(ctx, `SELECT layout_hash FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, file.Location).Scan(&layout); err != nil {
			return err
		}
		if err = fields.validate(layout, file.RowCount); err != nil {
			return err
		}
		b, e := json.Marshal(fields)
		if e != nil {
			return e
		}
		wire = string(b)
	}
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET row_count=$5,unit_validation_version=$8,state='reclaim',ready_at=clock_timestamp(),record_id_min=$9,record_id_max=$10,identity_range_version=$11,field_evidence=$12::jsonb,physical_layout_version=$13,record_hash_and=$14,record_hash_or=$15,hash_range_version=$16
WHERE namespace=$1 AND scope=$2 AND location=$3 AND work_attempt=$4 AND state='building' AND unit_id=$6 AND unit_version=$7`, a.namespace, w.Scope, file.Location, w.Attempt, file.RowCount, file.UnitID, file.UnitVersion, projectionUnitValidationVersion, lower, upper, rangeVersion, wire, projectionPhysicalLayoutVersion, hashAnd, hashOr, hashVersion)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return errors.Join(ErrEvidence, e)
	}
	res, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_files SET row_count=$4 WHERE namespace=$1 AND root_location=$2 AND location=$3 AND row_count IS NULL`, a.namespace, root, file.Location, file.RowCount)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return errors.Join(ErrEvidence, e)
	}
	return tx.Commit()
}

// Source inventory advances in its existing bounded checkpoints. An independent
// head prevents artifact preparation from replacing active schema job progress.
// Initial backfill may span retries; sealed outputs can be reused without reading
// their raw source again. Each turn retains the existing 45-second deadline.
func (a *Admission) buildProjectionFiles(ctx context.Context, reader *QueryReader, cut QueryCut, w projectionArtifactWork, root projectionArtifact) (out projectionArtifact, resultErr error) {
	out = root
	snapshot := cut.tables[w.Collection.CollectionID]
	source := &schemaSnapshot{reader: reader, cut: cut, collection: w.Collection, inventoryOwner: projectionInventoryOwner}
	inventory, supported, err := source.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), nil)
	if err != nil {
		return out, err
	}
	if !supported || inventory.Count() == 0 {
		// Unsupported Iceberg layouts keep exact native semantics, not guessed
		// position-delete handling. Empty native tables need a typed empty file.
		return a.store.buildProjectionArtifact(ctx, w.Collection, snapshot, root)
	}
	db, err := a.store.open(ctx)
	if err != nil {
		return out, err
	}
	defer db.Close()
	var completed, count, high int
	if err = a.control.QueryRowContext(ctx, `SELECT count(row_count),count(*),coalesce(max(ordinal),0) FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2`, a.namespace, root.Location).Scan(&completed, &count, &high); err != nil {
		return out, err
	}
	if count != high || count > completed+1 || completed > inventory.Count() {
		return out, ErrEvidence
	}
	// A failed initial publication can leave verified units without a
	// published root. Probe them before dispatch, using the same eligibility
	// checks and locked attachment as a normal incremental publication.
	var reusable bool
	err = a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_objects
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND version=$4 AND layout_hash=$5 AND unit_id<>''
AND row_count IS NOT NULL AND state IN ('current','reclaim') AND unit_validation_version=$6 AND physical_layout_version=$7)`,
		a.namespace, w.Scope, root.TableUUID, root.Version, root.LayoutHash, projectionUnitValidationVersion, projectionPhysicalLayoutVersion).Scan(&reusable)
	if err != nil {
		return out, err
	}
	after := ""
	if completed > 0 {
		last, err := inventory.Unit(ctx, completed-1)
		if err != nil {
			return out, err
		}
		after = last.ID
	}
	startedAt := completed
	for completed < inventory.Count() {
		rows, err := source.inventoryRows(ctx, source.inventory.build, "unit", after, "", projectionFilePageSize)
		if err != nil {
			return out, err
		}
		if len(rows) != min(projectionFilePageSize, inventory.Count()-completed) {
			return out, ErrEvidence
		}
		page := make([]schemaFile, len(rows))
		for i, row := range rows {
			f := &page[i]
			if row.Ordinal != completed+i+1 || json.Unmarshal(row.Value, f) != nil ||
				f.Unit.ID != row.Key || !f.validSchemaRange() || f.Unit.MaxRecords != f.unitEnd()-f.RangeStart {
				return out, ErrEvidence
			}
		}
		after = rows[len(rows)-1].Key
		for len(page) > 0 {
			if reusable && len(page) > 1 {
				reused, err := a.reuseProjectionPrefix(ctx, w, root, completed+1, page)
				if err != nil {
					return out, err
				}
				completed += reused
				page = page[reused:]
			}
			if len(page) == 0 {
				break
			}
			units := 0
			if a.store.projectionPreparation != nil {
				// Yield after making progress instead of starting another
				// remote batch in the final third of this 45-second turn.
				if deadline, ok := ctx.Deadline(); ok && completed > startedAt && time.Until(deadline) < 15*time.Second {
					return out, schemacatalog.ErrPending
				}
				units, err = a.buildSparkProjectionUnits(ctx, db, w, root, snapshot, source, page, completed+1, reusable)
				if err != nil {
					return out, err
				}
			}
			if units == 0 {
				if err = a.buildProjectionUnit(ctx, db, w, root, snapshot, source, page[0], int64(completed+1)); err != nil {
					return out, err
				}
				units = 1
			}
			completed += units
			page = page[units:]
		}
	}
	return a.writeProjectionManifest(ctx, db, root, source.inventory)
}

func (a *Admission) buildProjectionUnit(ctx context.Context, db *sql.DB, w projectionArtifactWork, root projectionArtifact, snapshot TableSnapshot, source *schemaSnapshot, physical schemaFile, ordinal int64) error {
	file, reused, err := a.reserveProjectionFile(ctx, w, root, snapshot, physical.Unit, ordinal)
	if err != nil || reused {
		return err
	}
	walk := inventoryUnitDeletes(snapshot, physical, func(ctx context.Context, after string, limit int) ([]nativeInventoryRow, error) {
		return source.inventoryRows(ctx, source.inventory.build, "link", after, hashString(physical.Path), limit)
	})
	var fields projectionFieldEvidence
	var identity projectionIdentityRange
	file.RowCount, err = a.store.writeProjectionObject(ctx, file.Location, func(local string) (int64, error) {
		var rows int64
		var writeErr error
		rows, fields, identity, writeErr = writeProjectionUnitFile(ctx, db, w.Collection, physical, walk, snapshot.projections, local)
		return rows, writeErr
	})

	if err != nil {
		return err
	}
	return a.sealProjectionFile(ctx, w, root.Location, file, &fields, identity)
}

// Retain the one private build across bounded turns. It has no descriptor and
// therefore cannot be queried. The durable job keeps its source/layout across
// turns. A subsequent job retires abandoned private roots; sealed parts can
// still be reused by source-unit identity.
func (a *Admission) resumeProjectionArtifact(ctx context.Context, w projectionArtifactWork, planned projectionArtifact) (projectionArtifact, bool, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return planned, false, err
	}
	defer tx.Rollback()
	if err = a.lockProjectionCollection(ctx, tx, w.Scope); err != nil {
		return planned, false, err
	}
	var attempt int64
	if err = tx.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND scope=$2 AND lease_until>clock_timestamp() FOR UPDATE`, a.namespace, w.Scope).Scan(&attempt); err != nil || attempt != w.Attempt {
		return planned, false, errors.Join(ErrConflict, err)
	}
	var location string
	err = tx.QueryRowContext(ctx, `SELECT o.location FROM lake_admission.projection_artifact_objects o
WHERE o.namespace=$1 AND o.scope=$2 AND o.state='building' AND o.unit_id='' AND o.table_uuid=$3 AND o.snapshot_id=$4 AND o.layout_hash=$5 AND o.version=$6
AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f
 JOIN lake_admission.projection_artifact_objects child ON child.namespace=f.namespace AND child.location=f.location
 WHERE f.namespace=o.namespace AND f.root_location=o.location AND f.row_count IS NOT NULL AND child.unit_validation_version<>$7)
ORDER BY o.created_at,o.location LIMIT 1 FOR UPDATE OF o`, a.namespace, w.Scope, planned.TableUUID, planned.SnapshotID, planned.LayoutHash, planned.Version, projectionUnitValidationVersion).Scan(&location)
	resumed := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return planned, false, err
	}
	if resumed {
		planned.Location = location
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET work_attempt=$3 WHERE namespace=$1 AND location=$2`, a.namespace, location, w.Attempt); err != nil {
			return planned, false, err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity' WHERE namespace=$1 AND scope=$2 AND state='building' AND unit_id='' AND location<>$3`, a.namespace, w.Scope, planned.Location); err != nil {
		return planned, false, err
	}
	return planned, resumed, tx.Commit()
}

func (a *Admission) writeProjectionManifest(ctx context.Context, db *sql.DB, root projectionArtifact, inventory *nativeUnitInventory) (out projectionArtifact, resultErr error) {
	out = root
	expected := int64(inventory.Count())
	name := fmt.Sprintf("lake_projection_manifest_%d", queryStageSequence.Add(1))
	table := "temp.main." + name
	owner := querySQL{stagedTables: []string{table}}
	defer func() { resultErr = errors.Join(resultErr, owner.cleanupStages(db)) }()
	if _, err := db.ExecContext(ctx, "CREATE TEMP TABLE "+name+"(ordinal BIGINT,unit_id VARCHAR,unit_version VARCHAR,location VARCHAR,row_count BIGINT,prefix VARCHAR)"); err != nil {
		return out, err
	}
	out.FilesHash = queryspec.ArtifactFilesSeed(root)
	afterUnit := ""
	for out.FileCount < expected {
		page, err := a.projectionFilePage(ctx, a.control, scopeKey(inventory.snap.collection), root, out.FileCount)
		if err != nil {
			return out, err
		}
		if len(page) == 0 {
			return out, ErrEvidence
		}
		units, err := inventory.snap.inventoryRows(ctx, inventory.build, "unit", afterUnit, "", projectionFilePageSize)
		if err != nil {
			return out, err
		}
		if len(units) != len(page) {
			return out, ErrEvidence
		}
		values := make([]string, 0, len(page))
		args := make([]any, 0, len(page)*6)
		for i, e := range page {
			var physical schemaFile
			if json.Unmarshal(units[i].Value, &physical) != nil || int64(units[i].Ordinal) != e.ordinal || physical.Unit.ID != e.file.UnitID || physical.Unit.Version != e.file.UnitVersion || e.file.RowCount > physical.Unit.MaxRecords {
				return out, ErrEvidence
			}
			if e.ordinal != out.FileCount+1 || e.file.RowCount < 0 || e.file.RowCount > math.MaxInt64-out.RowCount {
				return out, ErrEvidence
			}
			out.FilesHash = queryspec.ArtifactFilesPrefix(out.FilesHash, e.file)
			values = append(values, "(?,?,?,?,?,?)")
			args = append(args, e.ordinal, e.file.UnitID, e.file.UnitVersion, e.file.Location, e.file.RowCount, out.FilesHash)
			out.FileCount++
			out.RowCount += e.file.RowCount
			afterUnit = e.file.UnitID
		}
		if _, err = db.ExecContext(ctx, "INSERT INTO "+table+" VALUES "+strings.Join(values, ","), args...); err != nil {
			return out, err
		}
	}
	if out.FileCount != expected {
		return out, ErrEvidence
	}
	_, err := a.store.writeProjectionObject(ctx, root.Location, func(local string) (int64, error) {
		var rows int64
		if err := db.QueryRowContext(ctx, "COPY (SELECT * FROM "+table+" ORDER BY ordinal) TO "+bulkSQLLiteral(local)+" (FORMAT PARQUET,COMPRESSION ZSTD)").Scan(&rows); err != nil {
			return 0, err
		}
		if rows != out.FileCount {
			return 0, ErrEvidence
		}
		return rows, nil
	})
	if err != nil {
		return out, err
	}
	return out, nil
}

// Iceberg exposes newly added projection columns as NULL in older files. A
// physical unit read must preserve that behavior, not invent coverage or fail
// binding an otherwise valid historical source file.
func projectionUnitSource(ctx context.Context, db *sql.DB, source string, args []any, layout []scalarProjection) (string, []any, func() error, error) {
	rows, err := db.QueryContext(ctx, "DESCRIBE SELECT * FROM "+source, args...)
	if err != nil {
		return "", nil, nil, err
	}
	columns := map[string]bool{}
	for rows.Next() {
		var name, typ, nullable string
		var key, def, extra sql.NullString
		if err = rows.Scan(&name, &typ, &nullable, &key, &def, &extra); err != nil {
			rows.Close()
			return "", nil, nil, err
		}
		columns[name] = true
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", nil, nil, err
	}
	complete := true
	for _, p := range layout {
		complete = complete && columns[p.Alias] && columns[p.Alias+"_s"] && columns[p.Alias+"_h"]
	}
	if !complete && columns["raw_bytes"] && columns["profile_json"] && columns["content_hash"] {
		return projectionBackfillSource(ctx, db, source, args, layout)
	}
	output := queryspec.ProjectionIdentityColumns()
	// Only used transiently to distinguish missing scalar fields from invalid
	// ancestors during field-evidence preparation. Never copied to typed output.
	if columns["raw_bytes"] {
		output = append(output, "raw_bytes")
	} else {
		output = append(output, "NULL::BLOB AS raw_bytes")
	}
	for _, p := range layout {
		for _, c := range []struct{ name, typ string }{{p.Alias, p.SQLType()}, {p.Alias + "_s", "INTEGER"}, {p.Alias + "_h", "VARCHAR"}} {
			if columns[c.name] {
				output = append(output, c.name)
			} else {
				output = append(output, "NULL::"+c.typ+" AS "+c.name)
			}
		}
	}
	return "(SELECT " + strings.Join(output, ",") + " FROM " + source + ")", args, nil, nil
}
