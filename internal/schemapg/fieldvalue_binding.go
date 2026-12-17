package schemapg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// One private schema per active derived job, not a history of every write.
// Fields/range checkpoints reuse the indexed schema store. No private metadata
// is visible through the owning repository's catalog/model namespace.
const fieldValueEnrollmentDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.field_value_enrollments (
 namespace TEXT NOT NULL, binding TEXT NOT NULL, private_namespace TEXT NOT NULL UNIQUE,
 source BYTEA NOT NULL, retired BOOLEAN NOT NULL DEFAULT false,
 PRIMARY KEY(namespace,binding), CHECK(octet_length(source)<=32768)
);
CREATE INDEX IF NOT EXISTS field_value_enrollment_cleanup
 ON json_schema.field_value_enrollments(namespace,binding) WHERE retired;
`

func (r *Repository) enrollmentNamespace(binding string) (string, error) {
	if len(binding) != 48 {
		return "", schemacatalog.ErrNotReady
	}
	if _, err := hex.DecodeString(binding); err != nil {
		return "", schemacatalog.ErrNotReady
	}
	wire, _ := json.Marshal([]string{r.namespace, binding})
	h := sha256.Sum256(wire)
	return "field-value-enrollment:" + hex.EncodeToString(h[:]), nil
}

// Called in the job-claim transaction, after the source pin/attempt is checked.
// A matching current schema is copied server-side while the binding is locked.
// An unfinished private build can switch to that completed schema.
func (r *Repository) BindFieldValueEnrollment(ctx context.Context, tx *sql.Tx, binding string, expected jsonprofile.Source) error {
	ns, err := r.enrollmentNamespace(binding)
	if err != nil || expected.Collection.Validate() != nil || expected.Snapshot == "" || expected.Slice == "" {
		return schemacatalog.ErrNotReady
	}
	wire, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.field_value_enrollments(namespace,binding,private_namespace,source)
VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, r.namespace, binding, ns, wire); err != nil {
		return err
	}
	var stored []byte
	var retired bool
	var storedNS string
	if err = tx.QueryRowContext(ctx, `SELECT source,retired,private_namespace FROM json_schema.field_value_enrollments WHERE namespace=$1 AND binding=$2 FOR UPDATE`, r.namespace, binding).Scan(&stored, &retired, &storedNS); err != nil {
		return err
	}
	if retired || string(stored) != string(wire) || storedNS != ns {
		return schemacatalog.ErrConflict
	}
	var sealed bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3)`,
		ns, expected.TenantID, expected.CollectionID).Scan(&sealed); err != nil || sealed {
		return err
	}
	// Publication changes catalog_id under this same row lock. The generation
	// and its indexed fields cannot be replaced or pruned while we copy them.
	var id int64
	var header []byte
	var version int
	err = tx.QueryRowContext(ctx, `SELECT catalog_id,header,discovery_version FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3 FOR SHARE`, r.namespace, expected.TenantID, expected.CollectionID).Scan(&id, &header, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var p jsonprofile.Summary
	if json.Unmarshal(header, &p) != nil || p.Source != expected || !p.Complete || p.Range != nil || p.RecordsSeen != p.RecordsProfiled || p.Version != jsonprofile.Version || version != jsonprofile.DiscoveryVersion {
		return nil
	}
	var copyID int64
	if err = tx.QueryRowContext(ctx, `INSERT INTO json_schema.generations(namespace,tenant,collection) VALUES($1,$2,$3) RETURNING id`, ns, expected.TenantID, expected.CollectionID).Scan(&copyID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.current(namespace,tenant,collection,revision,catalog_id,profile,header,discovery_version,indexed_only) VALUES($1,$2,$3,1,$4,$5,$5,$6,true)`, ns, expected.TenantID, expected.CollectionID, copyID, header, version); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.fields(catalog_id,field_id,path,path_prefix,search,types,field) SELECT $1,field_id,path,path_prefix,search,types,field FROM json_schema.fields WHERE catalog_id=$2`, copyID, id); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.discovery_fields(catalog_id,field_id,signature) SELECT $1,field_id,signature FROM json_schema.discovery_fields WHERE catalog_id=$2`, copyID, id)
	return err
}

type enrollmentSource struct{ snapshot schemacatalog.Snapshot }

func (s enrollmentSource) Open(_ context.Context, c jsonprofile.Collection) (schemacatalog.Snapshot, error) {
	if s.snapshot.Identity().Collection != c {
		return nil, schemacatalog.ErrNotReady
	}
	return s.snapshot, nil
}
func (enrollmentSource) Discover(context.Context, string, int) ([]jsonprofile.Collection, string, error) {
	return nil, "", nil
}

func (r *Repository) LoadBoundFieldValueEnrollment(ctx context.Context, binding string, expected jsonprofile.Source, snapshot schemacatalog.Snapshot) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error) {
	var empty jsonprofile.Summary
	ns, err := r.enrollmentNamespace(binding)
	if err != nil || snapshot == nil || snapshot.Identity() != expected {
		return empty, nil, schemacatalog.ErrNotReady
	}
	// The shared ownership lock prevents retirement/cleanup while a bounded
	// profiling turn is active, including after a caller loses its claim lease.
	guard, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, nil, err
	}
	defer guard.Rollback()
	var wire []byte
	var storedNS string
	err = guard.QueryRowContext(ctx, `SELECT source,private_namespace FROM json_schema.field_value_enrollments WHERE namespace=$1 AND binding=$2 AND NOT retired FOR SHARE`, r.namespace, binding).Scan(&wire, &storedNS)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, nil, schemacatalog.ErrConflict
	}
	if err != nil {
		return empty, nil, err
	}
	var source jsonprofile.Source
	if json.Unmarshal(wire, &source) != nil || source != expected || storedNS != ns {
		return empty, nil, schemacatalog.ErrNotReady
	}
	private, _ := New(r.db, ns)
	private.privateEnrollment = true
	p, signatures, err := private.LoadFieldValueEnrollment(ctx, expected)
	if err == nil {
		return p, signatures, nil
	}
	if !errors.Is(err, schemacatalog.ErrNotFound) {
		return empty, nil, err
	} // corrupt/sealed metadata never silently rebuilt
	service, err := schemacatalog.New(enrollmentSource{snapshot}, private, jsonprofile.DefaultLimits())
	if err != nil {
		return empty, nil, err
	}
	// Recovery uses the normal bounded, checkpointed range/unit profiler on the
	// existing protected cut. ErrPending resumes that progress, never latest.
	if _, err = service.Refresh(ctx, expected.Collection); err != nil {
		return empty, nil, err
	}
	return private.LoadFieldValueEnrollment(ctx, expected)
}

// Retirement commits with job completion/abandonment, never on a mere timeout.
func (r *Repository) ReleaseFieldValueEnrollment(ctx context.Context, tx *sql.Tx, binding string) error {
	if _, err := r.enrollmentNamespace(binding); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE json_schema.field_value_enrollments SET retired=true WHERE namespace=$1 AND binding=$2`, r.namespace, binding)
	return err
}

// A bounded metadata-only cleanup turn. No source objects or user schema rows
// are deleted; a durable retirement marker survives until all private rows go.
func (r *Repository) PruneFieldValueEnrollments(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var binding, ns string
	err = tx.QueryRowContext(ctx, `SELECT binding,private_namespace FROM json_schema.field_value_enrollments WHERE namespace=$1 AND retired ORDER BY binding LIMIT 1 FOR UPDATE SKIP LOCKED`, r.namespace).Scan(&binding, &ns)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	want, err := r.enrollmentNamespace(binding)
	if err != nil || ns != want || !strings.HasPrefix(ns, "field-value-enrollment:") {
		return schemacatalog.ErrNotReady
	}
	for _, table := range []string{"current", "range_heads", "inventories", "checkpoints", "units", "range_units", "range_aggregates"} {
		if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.`+table+` WHERE ctid IN (SELECT ctid FROM json_schema.`+table+` WHERE namespace=$1 LIMIT 128)`, ns); err != nil {
			return err
		}
	}
	// Drain children before parent cascades, including wide field/range builds.
	for _, item := range []struct{ table, key string }{{"discovery_postings", "catalog_id"}, {"discovery_fields", "catalog_id"}, {"fields", "catalog_id"}, {"range_work", "build"}, {"navigation_documents", "generation_id"}, {"navigation_nodes", "generation_id"}} {
		if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.`+item.table+` WHERE ctid IN (SELECT x.ctid FROM json_schema.`+item.table+` x JOIN json_schema.generations g ON g.id=x.`+item.key+` WHERE g.namespace=$1 LIMIT 128)`, ns); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM json_schema.generations g WHERE namespace=$1
AND NOT EXISTS(SELECT 1 FROM json_schema.fields x WHERE x.catalog_id=g.id)
AND NOT EXISTS(SELECT 1 FROM json_schema.discovery_fields x WHERE x.catalog_id=g.id)
AND NOT EXISTS(SELECT 1 FROM json_schema.range_work x WHERE x.build=g.id)
AND NOT EXISTS(SELECT 1 FROM json_schema.navigation_documents x WHERE x.generation_id=g.id)
AND NOT EXISTS(SELECT 1 FROM json_schema.navigation_nodes x WHERE x.generation_id=g.id)`, ns)
	if err != nil {
		return err
	}
	var remains bool
	for _, table := range []string{"generations", "inventories", "checkpoints", "units", "range_units", "range_aggregates"} {
		var found bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM json_schema.`+table+` WHERE namespace=$1)`, ns).Scan(&found); err != nil {
			return err
		}
		remains = remains || found
	}
	if !remains {
		if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.field_value_enrollments WHERE namespace=$1 AND binding=$2 AND retired`, r.namespace, binding); err != nil {
			return err
		}
	}
	return tx.Commit()
}
