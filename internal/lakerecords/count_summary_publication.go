package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"jsonstorage/internal/fieldvalue"
)

const countSummaryProjectionDDL = `CREATE TABLE IF NOT EXISTS lake_admission.count_summary_projections (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, generation TEXT NOT NULL,
 values_table_name TEXT NOT NULL, values_table_uuid TEXT NOT NULL, values_snapshot TEXT NOT NULL,
 fields_table_name TEXT NOT NULL, fields_table_uuid TEXT NOT NULL, fields_snapshot TEXT NOT NULL,
 source_proof TEXT NOT NULL CHECK(length(source_proof)=64),
 value_rows BIGINT NOT NULL, field_rows BIGINT NOT NULL,
 layout TEXT NOT NULL, extraction_version TEXT NOT NULL, normalization_version TEXT NOT NULL,
 digest_key_id TEXT NOT NULL, sources JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,tenant)
);
ALTER TABLE lake_admission.count_summary_projections
 DROP CONSTRAINT IF EXISTS count_summary_projections_value_rows_check,
 DROP CONSTRAINT IF EXISTS count_summary_projections_field_rows_check,
 DROP CONSTRAINT IF EXISTS count_summary_projection_row_counts;
ALTER TABLE lake_admission.count_summary_projections ADD CONSTRAINT count_summary_projection_row_counts
 CHECK(value_rows>=0 AND field_rows>=0 AND ((value_rows=0)=(field_rows=0)));
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_projection_pins (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, token TEXT NOT NULL,
 values_table_name TEXT NOT NULL, values_table_uuid TEXT NOT NULL, values_snapshot TEXT NOT NULL,
 values_metadata_location TEXT,
 fields_table_name TEXT NOT NULL, fields_table_uuid TEXT NOT NULL, fields_snapshot TEXT NOT NULL,
 fields_metadata_location TEXT,
 until_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '60 seconds',
 PRIMARY KEY(namespace,token),
 FOREIGN KEY(namespace,tenant) REFERENCES lake_admission.count_summary_projections(namespace,tenant)
);
CREATE INDEX IF NOT EXISTS count_summary_projection_pin_values
 ON lake_admission.count_summary_projection_pins(namespace,values_table_uuid,values_snapshot);
CREATE INDEX IF NOT EXISTS count_summary_projection_pin_fields
 ON lake_admission.count_summary_projection_pins(namespace,fields_table_uuid,fields_snapshot);
ALTER TABLE lake_admission.count_summary_projection_pins ADD COLUMN IF NOT EXISTS source_set_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_admission.count_summary_projection_pins ADD COLUMN IF NOT EXISTS source_set_version INTEGER NOT NULL DEFAULT 0;
UPDATE lake_admission.count_summary_projection_pins SET source_set_version=2 WHERE source_set_id<>'' AND source_set_version=0;
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_projection_uses (
 namespace TEXT NOT NULL, token TEXT NOT NULL, execution TEXT NOT NULL,
 PRIMARY KEY(namespace,token,execution),
 FOREIGN KEY(namespace,token) REFERENCES lake_admission.count_summary_projection_pins(namespace,token)
);
CREATE TABLE IF NOT EXISTS lake_admission.count_summary_projection_work (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 requested BIGINT NOT NULL DEFAULT 1 CHECK(requested>0),
 completed BIGINT NOT NULL DEFAULT 0 CHECK(completed>=0 AND completed<=requested),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(namespace,tenant)
);
CREATE TABLE IF NOT EXISTS lake_admission.digest_range_operations (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('register','expire','delete','stats')),
 payload BYTEA NOT NULL, checksum TEXT NOT NULL, cursor_position INTEGER NOT NULL DEFAULT 0 CHECK(cursor_position>=0),
 PRIMARY KEY(namespace,tenant)
);
CREATE TABLE IF NOT EXISTS lake_admission.digest_range_manifests (
 namespace TEXT NOT NULL,tenant TEXT NOT NULL,manifest BYTEA NOT NULL,checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,tenant)
);
CREATE INDEX IF NOT EXISTS count_summary_projection_work_pending
 ON lake_admission.count_summary_projection_work(namespace,ready_at,tenant)
 WHERE requested>completed;
INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant)
SELECT DISTINCT namespace,tenant FROM lake_admission.collections ON CONFLICT DO NOTHING;
`

type PublishedCountSummaryProjection struct {
	ValuesTable string                            `json:"values_table"`
	FieldsTable string                            `json:"fields_table"`
	Projection  fieldvalue.CountSummaryProjection `json:"projection"`
}

func countSummaryProjectionSources(ctx context.Context, q membershipSourceQuery, namespace, tenant string) ([]fieldvalue.CountSummarySource, error) {
	rows, err := q.QueryContext(ctx, `SELECT c.collection,w.source_table_uuid,w.source_snapshot,COALESCE(w.schema_snapshot_id,0),
w.expected_records,w.indexed_records,w.extraction_version,w.normalization_version,w.digest_key_id,
w.derived_table_uuid,w.derived_snapshot,COALESCE(w.derived_content_revision,'')
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'
AND w.derived_table_uuid IS NOT NULL AND w.derived_snapshot IS NOT NULL
ORDER BY c.collection`, namespace, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sources []fieldvalue.CountSummarySource
	var budget countSummarySourceBudget
	for rows.Next() {
		var collection, sourceUUID, sourceSnapshot, extraction, normalization, digestKey, occurrenceUUID, occurrenceSnapshot, contentRevision string
		var expected, indexed, schemaSnapshot int64
		if err = rows.Scan(&collection, &sourceUUID, &sourceSnapshot, &schemaSnapshot, &expected, &indexed, &extraction,
			&normalization, &digestKey, &occurrenceUUID, &occurrenceSnapshot, &contentRevision); err != nil {
			return nil, err
		}
		source := fieldvalue.CountSummarySource{Coverage: fieldvalue.Coverage{
			Scope:  fieldvalue.Scope{Tenant: tenant, Namespace: namespace, Collection: collection},
			Source: fieldvalue.SourceCut{TableUUID: sourceUUID, Snapshot: sourceSnapshot, SchemaSnapshotID: schemaSnapshot}, Status: "complete",
			ExpectedRecords: expected, IndexedRecords: indexed, Extraction: extraction,
			Normalization: normalization, DigestKeyID: digestKey},
			ContentRevision: contentRevision,
			Occurrences:     fieldvalue.SourceCut{TableUUID: occurrenceUUID, Snapshot: occurrenceSnapshot}}
		if err = budget.add(source); err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	if err = rows.Err(); err != nil || len(sources) == 0 {
		return nil, errors.Join(err, ErrEvidence)
	}
	if _, err = fieldvalue.CountSummarySourceProof(sources); err != nil {
		return nil, errors.Join(err, ErrEvidence)
	}
	return sources, nil
}

func (a *Admission) CountSummaryProjectionSources(ctx context.Context, tenant string) ([]fieldvalue.CountSummarySource, error) {
	if a == nil || a.control == nil || tenant == "" {
		return nil, ErrEvidence
	}
	return countSummaryProjectionSources(ctx, a.control, a.namespace, tenant)
}

func (a *Admission) PublishCountSummaryProjection(ctx context.Context, valuesTable, fieldsTable string,
	projection fieldvalue.CountSummaryProjection) error {
	if err := checkCountSummarySourceBudget(projection.Sources); err != nil {
		return err
	}
	if a == nil || a.control == nil || !identifier.MatchString(valuesTable) || !identifier.MatchString(fieldsTable) ||
		!projection.Complete() || projection.Namespace != a.namespace {
		return ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.publishCountSummaryProjection(ctx, tx, valuesTable, fieldsTable, projection); err != nil {
		return err
	}
	return tx.Commit()
}

func (a *Admission) publishCountSummaryProjection(ctx context.Context, tx *sql.Tx, valuesTable, fieldsTable string, projection fieldvalue.CountSummaryProjection) error {
	if err := checkCountSummarySourceBudget(projection.Sources); err != nil {
		return err
	}
	// A legacy worker whose lease expired may still return from engine IO.
	// Fence publication itself, not just scheduling, against profile activation.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, "count-publisher/"+a.namespace); err != nil {
		return err
	}
	var trinoOnly bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_queue_profiles WHERE namespace=$1)`, a.namespace).Scan(&trinoOnly); err != nil {
		return err
	}
	if trinoOnly && (projection.SourceSet == nil || projection.SourceSet.Version != fieldvalue.CountSummaryScopeSourceSetVersion) {
		return ErrConflict
	}
	if err := a.checkRetiredCountPublication(ctx, tx, projection); err != nil {
		return err
	}
	if err := a.lockCountSummaryLifecycle(ctx, tx, valuesTable, fieldsTable, false); err != nil {
		return err
	}
	if err := a.checkCountSummaryTablesLive(ctx, tx, valuesTable, fieldsTable); err != nil {
		return err
	}
	if projection.SourceSet != nil {
		if err := a.checkCountSourceSetTables(ctx, tx, valuesTable, fieldsTable, projection); err != nil {
			return err
		}
		if err := a.checkCountSourceSet(ctx, tx, projection, true, "FOR SHARE"); err != nil {
			return err
		}
	} else {
		current, err := countSummaryProjectionSources(ctx, tx, a.namespace, projection.Tenant)
		if err != nil || !projection.Covers(current) {
			return errors.Join(err, ErrConflict)
		}
	}
	wire, err := json.Marshal(projection.Sources)
	if projection.SourceSet != nil {
		wire, err = json.Marshal(projection.SourceSet)
	}
	if err != nil {
		return ErrEvidence
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projections
(namespace,tenant,generation,values_table_name,values_table_uuid,values_snapshot,
 fields_table_name,fields_table_uuid,fields_snapshot,source_proof,value_rows,field_rows,
 layout,extraction_version,normalization_version,digest_key_id,sources)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::jsonb)
ON CONFLICT(namespace,tenant) DO UPDATE SET generation=excluded.generation,
values_table_name=excluded.values_table_name,values_table_uuid=excluded.values_table_uuid,
values_snapshot=excluded.values_snapshot,fields_table_name=excluded.fields_table_name,
fields_table_uuid=excluded.fields_table_uuid,fields_snapshot=excluded.fields_snapshot,
source_proof=excluded.source_proof,value_rows=excluded.value_rows,field_rows=excluded.field_rows,
layout=excluded.layout,extraction_version=excluded.extraction_version,
normalization_version=excluded.normalization_version,digest_key_id=excluded.digest_key_id,
sources=excluded.sources,created_at=clock_timestamp()`, a.namespace, projection.Tenant, projection.Generation,
		valuesTable, projection.Values.TableUUID, projection.Values.Snapshot, fieldsTable,
		projection.Fields.TableUUID, projection.Fields.Snapshot, projection.SourceProof,
		projection.ValueRows, projection.FieldRows, projection.Layout, projection.Extraction,
		projection.Normalization, projection.DigestKeyID, wire)
	if err != nil {
		return err
	}
	return nil
}

func scanPublishedCountSummary(row *sql.Row, namespace, tenant string) (PublishedCountSummaryProjection, error) {
	var out PublishedCountSummaryProjection
	var wire []byte
	err := row.Scan(&out.ValuesTable, &out.Projection.Values.TableUUID, &out.Projection.Values.Snapshot,
		&out.FieldsTable, &out.Projection.Fields.TableUUID, &out.Projection.Fields.Snapshot,
		&out.Projection.Generation, &out.Projection.SourceProof, &out.Projection.ValueRows,
		&out.Projection.FieldRows, &out.Projection.Layout, &out.Projection.Extraction,
		&out.Projection.Normalization, &out.Projection.DigestKeyID, &wire)
	if err != nil {
		return out, err
	}
	out.Projection.Tenant, out.Projection.Namespace = tenant, namespace
	if len(wire) > 0 && wire[0] == '{' {
		if json.Unmarshal(wire, &out.Projection.SourceSet) != nil {
			return PublishedCountSummaryProjection{}, ErrEvidence
		}
	} else if json.Unmarshal(wire, &out.Projection.Sources) != nil {
		return PublishedCountSummaryProjection{}, ErrEvidence
	}
	// JSONB adds whitespace: enforce the canonical size, not the database's text
	// representation, so an exactly-at-limit descriptor remains readable.
	if err := checkCountSummarySourceBudget(out.Projection.Sources); err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	if !identifier.MatchString(out.ValuesTable) ||
		!identifier.MatchString(out.FieldsTable) || !out.Projection.Complete() {
		return PublishedCountSummaryProjection{}, ErrEvidence
	}
	return out, nil
}

func (a *Admission) CountSummaryProjection(ctx context.Context, tenant string) (PublishedCountSummaryProjection, error) {
	if a == nil || a.control == nil || tenant == "" {
		return PublishedCountSummaryProjection{}, ErrEvidence
	}
	out, err := scanPublishedCountSummary(a.control.QueryRowContext(ctx, `SELECT
values_table_name,values_table_uuid,values_snapshot,fields_table_name,fields_table_uuid,fields_snapshot,
generation,source_proof,value_rows,field_rows,layout,extraction_version,normalization_version,digest_key_id,sources
FROM lake_admission.count_summary_projections WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant), a.namespace, tenant)
	if err != nil {
		return out, err
	}
	if out.Projection.SourceSet != nil {
		if err := a.checkCountSourceSet(ctx, a.control, out.Projection, true, ""); err != nil {
			return PublishedCountSummaryProjection{}, err
		}
		return out, nil
	}
	current, err := a.CountSummaryProjectionSources(ctx, tenant)
	if err != nil || !out.Projection.Covers(current) {
		return PublishedCountSummaryProjection{}, errors.Join(err, fieldvalue.ErrIncompleteCoverage)
	}
	return out, nil
}

type CountSummaryProjectionLake struct {
	admission         *Admission
	open              OpenDB
	load              LoadTableSnapshot
	replace           RegisterBulkFiles
	catalog           string
	physicalNamespace string
}

func NewCountSummaryProjectionLake(a *Admission, open OpenDB, load LoadTableSnapshot, replace RegisterBulkFiles,
	catalog, physicalNamespace string) (*CountSummaryProjectionLake, error) {
	if a == nil || open == nil || load == nil || replace == nil || !identifier.MatchString(catalog) || !identifier.MatchString(physicalNamespace) {
		return nil, ErrEvidence
	}
	return &CountSummaryProjectionLake{admission: a, open: open, load: load, replace: replace,
		catalog: catalog, physicalNamespace: physicalNamespace}, nil
}

func countSummaryProjectionTables(namespace, tenant string) (string, string, error) {
	if !identifier.MatchString(namespace) || tenant == "" {
		return "", "", ErrEvidence
	}
	wire, _ := json.Marshal([]string{namespace, tenant})
	digest := sha256.Sum256(wire)
	suffix := hex.EncodeToString(digest[:26])
	return "csv_" + suffix, "csf_" + suffix, nil
}

func (l *CountSummaryProjectionLake) Ensure(ctx context.Context, tenant string) (string, string, error) {
	valuesTable, fieldsTable, err := countSummaryProjectionTables(l.admission.namespace, tenant)
	if err != nil {
		return "", "", err
	}
	err = l.ensureTables(ctx, valuesTable, fieldsTable)
	return valuesTable, fieldsTable, err
}

func (l *CountSummaryProjectionLake) ensureTables(ctx context.Context, valuesTable, fieldsTable string) error {
	if !identifier.MatchString(valuesTable) || !identifier.MatchString(fieldsTable) {
		return ErrEvidence
	}
	if err := l.ensureCountTable(ctx, valuesTable, true); err != nil {
		return err
	}
	return l.ensureCountTable(ctx, fieldsTable, false)
}

func countSummaryColumns(values bool) string {
	columns := `tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,value_type VARCHAR,digest_key_id VARCHAR,
keyed_records BIGINT,occurrences BIGINT,memberships BIGINT,distinct_values BIGINT,duplicate_values BIGINT,
max_multiplicity BIGINT,max_values_per_record BIGINT`
	if values {
		columns = `tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,value_type VARCHAR,value_digest VARCHAR,
digest_key_id VARCHAR,memberships BIGINT,occurrences BIGINT,known_noise BOOLEAN`
	}
	return columns
}

func (l *CountSummaryProjectionLake) ensureCountTable(ctx context.Context, name string, values bool) error {
	db, err := l.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+l.catalog+"."+l.physicalNamespace); err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s.%s (%s) WITH ('format-version'='2',
'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false','commit.manifest-merge.enabled'='false')`,
		l.catalog, l.physicalNamespace, name, countSummaryColumns(values)))
	return err
}

func (l *CountSummaryProjectionLake) verifyValues(ctx context.Context, snapshot TableSnapshot, tenant, namespace string, rows int64) error {
	db, err := l.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	var actual, invalid int64
	err = db.QueryRowContext(ctx, `SELECT count(*)::BIGINT,count(*) FILTER(WHERE tenant<>? OR namespace<>? OR
length(value_digest)<>64 OR memberships<1 OR occurrences<memberships OR (known_noise AND value_type<>'string'))::BIGINT
FROM iceberg_scan(?,snapshot_from_id:=?)`, tenant, namespace, snapshot.MetadataLocation, snapshot.SnapshotID).Scan(&actual, &invalid)
	if err != nil || actual != rows || invalid != 0 {
		return errors.Join(err, fmt.Errorf("count summary values rows=%d invalid=%d expected=%d", actual, invalid, rows))
	}
	return nil
}

func (l *CountSummaryProjectionLake) verifyFields(ctx context.Context, snapshot TableSnapshot, tenant, namespace string, rows int64) error {
	db, err := l.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	var actual, invalid int64
	err = db.QueryRowContext(ctx, `SELECT count(*)::BIGINT,count(*) FILTER(WHERE tenant<>? OR namespace<>? OR
keyed_records<1 OR occurrences<memberships OR memberships<keyed_records OR distinct_values<1 OR
duplicate_values<0 OR duplicate_values>distinct_values OR max_multiplicity<1 OR
max_multiplicity>keyed_records OR max_values_per_record<1 OR max_values_per_record>distinct_values)::BIGINT
FROM iceberg_scan(?,snapshot_from_id:=?)`, tenant, namespace, snapshot.MetadataLocation, snapshot.SnapshotID).Scan(&actual, &invalid)
	if err != nil || actual != rows || invalid != 0 {
		return errors.Join(err, fmt.Errorf("count summary fields rows=%d invalid=%d expected=%d", actual, invalid, rows))
	}
	return nil
}

func (l *CountSummaryProjectionLake) PublishPlan(ctx context.Context, dir string) (PublishedCountSummaryProjection, error) {
	plan, manifestDigest, err := LoadCountSummaryPlan(ctx, dir)
	if err != nil {
		return PublishedCountSummaryProjection{}, withBackgroundStage("count_summary_plan_load", err)
	}
	valueRows, fieldRows, err := plan.RowCounts()
	if err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	valueFiles, fieldFiles := plan.Artifacts()
	valuesTable, fieldsTable, err := l.Ensure(ctx, plan.Sources[0].Coverage.Tenant)
	if err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	publish := func(table, kind string, artifacts []CountSummaryArtifact) (TableSnapshot, error) {
		before, loadErr := l.load(ctx, table)
		if loadErr != nil {
			return TableSnapshot{}, loadErr
		}
		opHash := sha256.Sum256([]byte(manifestDigest + "\x00" + kind))
		operation := "count-summary-" + kind + "-" + hex.EncodeToString(opHash[:])
		files := make([]BulkRegistrationFile, 0, len(artifacts))
		emptyDigests := map[string]bool{}
		for _, artifact := range artifacts {
			// Multiple empty collections can produce identical typed empty files.
			// Retain their separate coverage receipts, register the bytes once.
			if artifact.Rows == 0 {
				if emptyDigests[artifact.SHA256] {
					continue
				}
				emptyDigests[artifact.SHA256] = true
			}
			files = append(files, BulkRegistrationFile{Source: artifact.Path, Digest: artifact.SHA256, Rows: artifact.Rows, Bytes: artifact.FileBytes})
		}
		if replaceErr := l.replace(ctx, table, before, operation, files); replaceErr != nil {
			return TableSnapshot{}, replaceErr
		}
		after, loadErr := l.load(ctx, table)
		if loadErr != nil || after.TableUUID != before.TableUUID || after.SnapshotID <= 0 {
			return TableSnapshot{}, errors.Join(loadErr, ErrEvidence)
		}
		return after, nil
	}
	valuesSnapshot, err := publish(valuesTable, "values", valueFiles)
	if err != nil {
		return PublishedCountSummaryProjection{}, withBackgroundStage("count_summary_values_publish", err)
	}
	fieldsSnapshot, err := publish(fieldsTable, "fields", fieldFiles)
	if err != nil {
		return PublishedCountSummaryProjection{}, withBackgroundStage("count_summary_fields_publish", err)
	}
	tenant, namespace := plan.Sources[0].Coverage.Tenant, plan.Sources[0].Coverage.Namespace
	if err = l.verifyValues(ctx, valuesSnapshot, tenant, namespace, valueRows); err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	if err = l.verifyFields(ctx, fieldsSnapshot, tenant, namespace, fieldRows); err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	generation := "g_" + plan.InputProof
	projection := fieldvalue.CountSummaryProjection{Tenant: tenant, Namespace: namespace, Generation: generation,
		Values:  fieldvalue.SourceCut{TableUUID: valuesSnapshot.TableUUID, Snapshot: strconv.FormatInt(valuesSnapshot.SnapshotID, 10)},
		Fields:  fieldvalue.SourceCut{TableUUID: fieldsSnapshot.TableUUID, Snapshot: strconv.FormatInt(fieldsSnapshot.SnapshotID, 10)},
		Sources: plan.Sources, SourceProof: plan.SourceProof, ValueRows: valueRows, FieldRows: fieldRows,
		Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion,
		Normalization: fieldvalue.NormalizationVersion, DigestKeyID: plan.Sources[0].Coverage.DigestKeyID}
	if !projection.Complete() {
		return PublishedCountSummaryProjection{}, ErrEvidence
	}
	if err = l.admission.PublishCountSummaryProjection(ctx, valuesTable, fieldsTable, projection); err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	return PublishedCountSummaryProjection{ValuesTable: valuesTable, FieldsTable: fieldsTable, Projection: projection}, nil
}
