package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// CountSummaryProjectionCut pins both physical snapshots behind one logical
// descriptor. A concurrent replacement may advance either table, but a query
// continues against this exact pair or fails before execution.
type CountSummaryProjectionCut struct {
	Published PublishedCountSummaryProjection
	Values    TableSnapshot
	Fields    TableSnapshot
	token     string
	owner     *Admission
}

func (c CountSummaryProjectionCut) Valid() bool {
	return c.owner != nil && c.Published.Projection.Complete() && validSnapshot(c.Values) && validSnapshot(c.Fields) &&
		c.Values.TableUUID == c.Published.Projection.Values.TableUUID &&
		fmtSnapshot(c.Values.SnapshotID) == c.Published.Projection.Values.Snapshot &&
		c.Fields.TableUUID == c.Published.Projection.Fields.TableUUID &&
		fmtSnapshot(c.Fields.SnapshotID) == c.Published.Projection.Fields.Snapshot && c.token != ""
}

func (a *Admission) CaptureCountSummaryProjectionCut(ctx context.Context, tenant string, load LoadTableSnapshot) (CountSummaryProjectionCut, error) {
	var out CountSummaryProjectionCut
	if a == nil || a.control == nil || tenant == "" || load == nil {
		return out, ErrEvidence
	}
	token, err := protectionToken()
	if err != nil {
		return out, err
	}
	tx, err := a.control.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	published, err := scanPublishedCountSummary(tx.QueryRowContext(ctx, `SELECT
values_table_name,values_table_uuid,values_snapshot,fields_table_name,fields_table_uuid,fields_snapshot,
generation,source_proof,value_rows,field_rows,layout,extraction_version,normalization_version,digest_key_id,sources
FROM lake_admission.count_summary_projections WHERE namespace=$1 AND tenant=$2 FOR SHARE`, a.namespace, tenant), a.namespace, tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return out, err
	}
	sourceSetID := ""
	sourceSetVersion := 0
	if published.Projection.SourceSet != nil {
		sourceSetID = published.Projection.SourceSet.ID
		sourceSetVersion = published.Projection.SourceSet.Version
		if err = a.checkCountSourceSet(ctx, tx, published.Projection, true, ""); err != nil {
			return out, err
		}
	} else {
		current, e := countSummaryProjectionSources(ctx, tx, a.namespace, tenant)
		if e != nil || !published.Projection.Covers(current) {
			return out, errors.Join(e, fieldvalue.ErrIncompleteCoverage)
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.count_summary_projection_pins p
WHERE p.namespace=$1 AND p.tenant=$2 AND p.until_at<=clock_timestamp()
AND NOT EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_uses u
 WHERE u.namespace=p.namespace AND u.token=p.token)`, a.namespace, tenant); err != nil {
		return out, err
	}
	var pins int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.count_summary_projection_pins
WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&pins); err != nil {
		return out, err
	}
	if pins >= MaxProtectedCuts {
		return out, ErrBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_pins
(namespace,tenant,token,values_table_name,values_table_uuid,values_snapshot,
 fields_table_name,fields_table_uuid,fields_snapshot,source_set_id,source_set_version)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, a.namespace, tenant, token,
		published.ValuesTable, published.Projection.Values.TableUUID, published.Projection.Values.Snapshot,
		published.FieldsTable, published.Projection.Fields.TableUUID, published.Projection.Fields.Snapshot, sourceSetID, sourceSetVersion); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	loadExact := func(table string, source fieldvalue.SourceCut) (TableSnapshot, error) {
		snapshot, loadErr := load(ctx, table)
		if loadErr != nil || snapshot.TableUUID != source.TableUUID {
			return TableSnapshot{}, errors.Join(loadErr, ErrQueryVisibility)
		}
		want, parseErr := strconv.ParseInt(source.Snapshot, 10, 64)
		if parseErr != nil || want <= 0 {
			return TableSnapshot{}, ErrEvidence
		}
		snapshot.SnapshotID = want
		return snapshot, nil
	}
	values, err := loadExact(published.ValuesTable, published.Projection.Values)
	if err != nil {
		_ = a.releaseCountSummaryProjectionPin(context.Background(), token)
		return CountSummaryProjectionCut{}, err
	}
	fields, err := loadExact(published.FieldsTable, published.Projection.Fields)
	if err != nil {
		_ = a.releaseCountSummaryProjectionPin(context.Background(), token)
		return CountSummaryProjectionCut{}, err
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_pins
SET values_metadata_location=$3,fields_metadata_location=$4
WHERE namespace=$1 AND token=$2 AND values_metadata_location IS NULL AND fields_metadata_location IS NULL
AND until_at>clock_timestamp()`, a.namespace, token, values.MetadataLocation, fields.MetadataLocation)
	if err != nil {
		_ = a.releaseCountSummaryProjectionPin(context.Background(), token)
		return CountSummaryProjectionCut{}, err
	}
	if changed, rowsErr := result.RowsAffected(); rowsErr != nil || changed != 1 {
		_ = a.releaseCountSummaryProjectionPin(context.Background(), token)
		return CountSummaryProjectionCut{}, errors.Join(rowsErr, ErrQueryCut)
	}
	return CountSummaryProjectionCut{Published: published, Values: values, Fields: fields, token: token, owner: a}, nil
}

func (a *Admission) beginCountSummaryProjectionUse(ctx context.Context, cut CountSummaryProjectionCut) (string, error) {
	if !cut.Valid() || cut.owner != a {
		return "", ErrEvidence
	}
	execution, err := protectionToken()
	if err != nil {
		return "", err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if err = a.lockCountSummaryLifecycle(ctx, tx, cut.Published.ValuesTable, cut.Published.FieldsTable, false); err != nil {
		return "", err
	}
	if err = a.checkCountSummaryTablesLive(ctx, tx, cut.Published.ValuesTable, cut.Published.FieldsTable); err != nil {
		return "", err
	}
	var token string
	sourceSetID := ""
	sourceSetVersion := 0
	if cut.Published.Projection.SourceSet != nil {
		sourceSetID = cut.Published.Projection.SourceSet.ID
		sourceSetVersion = cut.Published.Projection.SourceSet.Version
	}
	err = tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.count_summary_projection_pins
WHERE namespace=$1 AND token=$2 AND tenant=$3 AND values_table_name=$4 AND values_table_uuid=$5 AND values_snapshot=$6
AND values_metadata_location=$7 AND fields_table_name=$8 AND fields_table_uuid=$9 AND fields_snapshot=$10
AND fields_metadata_location=$11 AND source_set_id=$12 AND source_set_version=$13 AND until_at>clock_timestamp() FOR UPDATE`, a.namespace, cut.token,
		cut.Published.Projection.Tenant, cut.Published.ValuesTable, cut.Values.TableUUID, fmtSnapshot(cut.Values.SnapshotID),
		cut.Values.MetadataLocation, cut.Published.FieldsTable, cut.Fields.TableUUID, fmtSnapshot(cut.Fields.SnapshotID),
		cut.Fields.MetadataLocation, sourceSetID, sourceSetVersion).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrQueryCut
	}
	if err != nil {
		return "", err
	}
	var uses int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.count_summary_projection_uses
WHERE namespace=$1 AND token=$2`, a.namespace, cut.token).Scan(&uses); err != nil {
		return "", err
	}
	if uses >= maxCutExecutions {
		return "", ErrBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_uses
(namespace,token,execution) VALUES($1,$2,$3)`, a.namespace, cut.token, execution); err != nil {
		return "", err
	}
	return execution, tx.Commit()
}

func (a *Admission) finishCountSummaryProjectionUse(cut CountSummaryProjectionCut, execution string) error {
	if execution == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `DELETE FROM lake_admission.count_summary_projection_uses
WHERE namespace=$1 AND token=$2 AND execution=$3`, a.namespace, cut.token, execution)
	return err
}

func (a *Admission) releaseCountSummaryProjectionPin(ctx context.Context, token string) error {
	if token == "" {
		return ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_pins SET until_at='-infinity'
WHERE namespace=$1 AND token=$2`, a.namespace, token)
	return err
}

func (a *Admission) ReleaseCountSummaryProjectionCut(ctx context.Context, cut CountSummaryProjectionCut) error {
	if !cut.Valid() || cut.owner != a {
		return ErrEvidence
	}
	return a.releaseCountSummaryProjectionPin(ctx, cut.token)
}

func (a *Admission) UseCountSummaryProjectionCut(ctx context.Context, cut CountSummaryProjectionCut,
	read func(context.Context, TableSnapshot, TableSnapshot) error) (result error) {
	if read == nil {
		return ErrEvidence
	}
	execution, err := a.beginCountSummaryProjectionUse(ctx, cut)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, a.finishCountSummaryProjectionUse(cut, execution)) }()
	return read(ctx, cut.Values, cut.Fields)
}
