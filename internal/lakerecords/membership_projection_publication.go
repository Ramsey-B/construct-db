package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

const membershipProjectionDDL = `CREATE TABLE IF NOT EXISTS lake_admission.membership_projections (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, generation TEXT NOT NULL,
 table_name TEXT NOT NULL, table_uuid TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 source_proof TEXT NOT NULL CHECK(length(source_proof)=64),
 rows BIGINT NOT NULL CHECK(rows>=0), objects INTEGER NOT NULL CHECK(objects>0),
 layout TEXT NOT NULL, extraction_version TEXT NOT NULL, normalization_version TEXT NOT NULL,
 digest_key_id TEXT NOT NULL, sources JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,tenant)
);
CREATE TABLE IF NOT EXISTS lake_admission.membership_projection_pins (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, token TEXT NOT NULL,
 table_name TEXT NOT NULL, table_uuid TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 metadata_location TEXT,
 until_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '60 seconds',
 PRIMARY KEY(namespace,token),
 FOREIGN KEY(namespace,tenant) REFERENCES lake_admission.membership_projections(namespace,tenant)
);
CREATE INDEX IF NOT EXISTS membership_projection_pin_snapshot
 ON lake_admission.membership_projection_pins(namespace,table_uuid,snapshot_id);
CREATE TABLE IF NOT EXISTS lake_admission.membership_projection_uses (
 namespace TEXT NOT NULL, token TEXT NOT NULL, execution TEXT NOT NULL,
 PRIMARY KEY(namespace,token,execution),
 FOREIGN KEY(namespace,token) REFERENCES lake_admission.membership_projection_pins(namespace,token)
);
CREATE TABLE IF NOT EXISTS lake_admission.membership_projection_work (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 requested BIGINT NOT NULL DEFAULT 1 CHECK(requested>0),
 completed BIGINT NOT NULL DEFAULT 0 CHECK(completed>=0 AND completed<=requested),
 attempt BIGINT NOT NULL DEFAULT 0 CHECK(attempt>=0),
 ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(namespace,tenant)
);
ALTER TABLE lake_admission.membership_projection_work ADD COLUMN IF NOT EXISTS build_state JSONB;
ALTER TABLE lake_admission.membership_projection_work ADD COLUMN IF NOT EXISTS pending_publication JSONB;
CREATE INDEX IF NOT EXISTS membership_projection_work_pending
 ON lake_admission.membership_projection_work(namespace,ready_at,tenant)
 WHERE requested>completed;
INSERT INTO lake_admission.membership_projection_work(namespace,tenant)
SELECT DISTINCT namespace,tenant FROM lake_admission.collections ON CONFLICT DO NOTHING;
`

var membershipProjectionGeneration = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)

type PublishedMembershipProjection struct {
	Table      string                          `json:"table"`
	Projection fieldvalue.MembershipProjection `json:"projection"`
}

type membershipSourceQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func membershipProjectionSources(ctx context.Context, q membershipSourceQuery, namespace, tenant string) ([]fieldvalue.MembershipSource, error) {
	rows, err := q.QueryContext(ctx, `SELECT c.collection,w.source_table_uuid,w.source_snapshot,COALESCE(w.schema_snapshot_id,0),
w.expected_records,w.indexed_records,w.extraction_version,w.normalization_version,w.digest_key_id,
w.posting_table_uuid,w.posting_snapshot,COALESCE(w.posting_content_revision,'')
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'
AND w.posting_table_uuid IS NOT NULL AND w.posting_snapshot IS NOT NULL
ORDER BY c.collection`, namespace, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sources []fieldvalue.MembershipSource
	for rows.Next() {
		var collection, sourceUUID, sourceSnapshot, extraction, normalization, digestKey, postingUUID, postingSnapshot, contentRevision string
		var expected, indexed, schemaSnapshot int64
		if err = rows.Scan(&collection, &sourceUUID, &sourceSnapshot, &schemaSnapshot, &expected, &indexed, &extraction,
			&normalization, &digestKey, &postingUUID, &postingSnapshot, &contentRevision); err != nil {
			return nil, err
		}
		source := fieldvalue.MembershipSource{
			Coverage: fieldvalue.Coverage{
				Scope:  fieldvalue.Scope{Tenant: tenant, Namespace: namespace, Collection: collection},
				Source: fieldvalue.SourceCut{TableUUID: sourceUUID, Snapshot: sourceSnapshot, SchemaSnapshotID: schemaSnapshot}, Status: "complete",
				ExpectedRecords: expected, IndexedRecords: indexed, Extraction: extraction,
				Normalization: normalization, DigestKeyID: digestKey,
			},
			ContentRevision: contentRevision,
			Postings:        fieldvalue.SourceCut{TableUUID: postingUUID, Snapshot: postingSnapshot},
		}
		if !source.Valid() {
			return nil, ErrEvidence
		}
		sources = append(sources, source)
	}
	if err = rows.Err(); err != nil || len(sources) == 0 {
		return nil, errors.Join(err, ErrEvidence)
	}
	if _, err = fieldvalue.MembershipSourceProof(sources); err != nil {
		return nil, errors.Join(err, ErrEvidence)
	}
	return sources, nil
}

func (a *Admission) MembershipProjectionSources(ctx context.Context, tenant string) ([]fieldvalue.MembershipSource, error) {
	if a == nil || a.control == nil || tenant == "" {
		return nil, ErrEvidence
	}
	return membershipProjectionSources(ctx, a.control, a.namespace, tenant)
}

// PublishMembershipProjection advances navigation authority only if every
// source coverage is still the exact cut used by the physical build.
func (a *Admission) PublishMembershipProjection(ctx context.Context, table string, projection fieldvalue.MembershipProjection) error {
	if a == nil || a.control == nil || !identifier.MatchString(table) || !projection.Complete() || projection.Namespace != a.namespace {
		return ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.publishMembershipTx(ctx, tx, table, projection); err != nil {
		return err
	}
	return tx.Commit()
}

func (a *Admission) publishMembershipTx(ctx context.Context, tx *sql.Tx, table string, projection fieldvalue.MembershipProjection) error {
	if !identifier.MatchString(table) || !projection.Complete() || projection.Namespace != a.namespace {
		return ErrEvidence
	}
	current, err := membershipProjectionSources(ctx, tx, a.namespace, projection.Tenant)
	if err != nil || !projection.Covers(current) {
		return errors.Join(err, ErrConflict)
	}
	wire, err := json.Marshal(projection.Sources)
	if err != nil || len(wire) > 4<<20 {
		return ErrEvidence
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.membership_projections
(namespace,tenant,generation,table_name,table_uuid,snapshot_id,source_proof,rows,objects,layout,
 extraction_version,normalization_version,digest_key_id,sources)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb)
ON CONFLICT(namespace,tenant) DO UPDATE SET generation=excluded.generation,table_name=excluded.table_name,
table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,source_proof=excluded.source_proof,
rows=excluded.rows,objects=excluded.objects,layout=excluded.layout,extraction_version=excluded.extraction_version,
normalization_version=excluded.normalization_version,digest_key_id=excluded.digest_key_id,sources=excluded.sources,
created_at=clock_timestamp()`, a.namespace, projection.Tenant, projection.Generation, table,
		projection.Projection.TableUUID, projection.Projection.Snapshot, projection.SourceProof, projection.Rows,
		projection.Objects, projection.Layout, projection.Extraction, projection.Normalization,
		projection.DigestKeyID, wire)
	if err != nil {
		return err
	}
	return nil
}

func (a *Admission) MembershipProjection(ctx context.Context, tenant string) (PublishedMembershipProjection, error) {
	var out PublishedMembershipProjection
	var wire []byte
	err := a.control.QueryRowContext(ctx, `SELECT table_name,generation,table_uuid,snapshot_id,source_proof,
rows,objects,layout,extraction_version,normalization_version,digest_key_id,sources
FROM lake_admission.membership_projections WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(
		&out.Table, &out.Projection.Generation, &out.Projection.Projection.TableUUID, &out.Projection.Projection.Snapshot,
		&out.Projection.SourceProof, &out.Projection.Rows, &out.Projection.Objects, &out.Projection.Layout,
		&out.Projection.Extraction, &out.Projection.Normalization, &out.Projection.DigestKeyID, &wire)
	if err != nil {
		return out, err
	}
	out.Projection.Tenant, out.Projection.Namespace = tenant, a.namespace
	if json.Unmarshal(wire, &out.Projection.Sources) != nil || !identifier.MatchString(out.Table) || !out.Projection.Complete() {
		return PublishedMembershipProjection{}, ErrEvidence
	}
	current, err := a.MembershipProjectionSources(ctx, tenant)
	if err != nil || !out.Projection.Covers(current) {
		return PublishedMembershipProjection{}, errors.Join(err, fieldvalue.ErrIncompleteCoverage)
	}
	return out, nil
}

type MembershipProjectionLake struct {
	admission         *Admission
	open              OpenDB
	load              LoadTableSnapshot
	owned             RegisterOwnedMembershipFiles
	catalog           string
	physicalNamespace string
}

// physicalNamespace names the Iceberg schema only. Logical source descriptors
// retain Admission.namespace, allowing multiple warehouses/control domains to
// use the common fieldvalue catalog schema without weakening their fences.
func NewMembershipProjectionLake(a *Admission, open OpenDB, load LoadTableSnapshot, owned RegisterOwnedMembershipFiles, catalog, physicalNamespace string) (*MembershipProjectionLake, error) {
	if a == nil || open == nil || load == nil || owned == nil || !identifier.MatchString(catalog) ||
		!identifier.MatchString(physicalNamespace) {
		return nil, ErrEvidence
	}
	l := &MembershipProjectionLake{admission: a, open: open, load: load, owned: owned, catalog: catalog,
		physicalNamespace: physicalNamespace}
	return l, nil
}

func membershipProjectionTable(namespace, tenant string) (string, error) {
	if !identifier.MatchString(namespace) || tenant == "" {
		return "", ErrEvidence
	}
	wire, _ := json.Marshal([]string{namespace, tenant})
	digest := sha256.Sum256(wire)
	return "m_" + hex.EncodeToString(digest[:28]), nil
}

func (l *MembershipProjectionLake) Ensure(ctx context.Context, tenant string) (string, error) {
	table, err := membershipProjectionTable(l.admission.namespace, tenant)
	if err != nil {
		return "", err
	}
	db, err := l.open(ctx)
	if err != nil {
		return "", err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+l.catalog+"."+l.physicalNamespace); err != nil {
		return "", err
	}
	_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s.%s (
tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,value_type VARCHAR,
value_digest VARCHAR,digest_key_id VARCHAR) WITH ('format-version'='2',
'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`,
		l.catalog, l.physicalNamespace, table))
	return table, err
}

func validMembershipArtifacts(artifacts []MembershipProjectionArtifact) (int64, error) {
	if len(artifacts) == 0 || len(artifacts) > 4096 {
		return 0, ErrEvidence
	}
	sorted := append([]MembershipProjectionArtifact(nil), artifacts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Lower < sorted[j].Lower })
	var rows int64
	var previous string
	for _, artifact := range sorted {
		if artifact.Path == "" || artifact.Rows < 0 || artifact.FileBytes <= 0 ||
			len(artifact.SHA256) != 64 || strings.Trim(artifact.SHA256, "0123456789abcdef") != "" {
			return 0, ErrEvidence
		}
		if artifact.Rows == 0 {
			if len(sorted) != 1 || artifact.RowGroups != 0 || artifact.Lower != "" || artifact.Upper != "" {
				return 0, ErrEvidence
			}
			continue
		}
		if artifact.RowGroups < 1 ||
			len(artifact.Lower) != 64 || len(artifact.Upper) != 64 || artifact.Lower > artifact.Upper ||
			previous != "" && previous >= artifact.Lower {
			return 0, ErrEvidence
		}
		rows += artifact.Rows
		previous = artifact.Upper
	}
	return rows, nil
}
