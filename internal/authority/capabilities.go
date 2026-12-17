package authority

import (
	"context"
	"regexp"

	"github.com/jackc/pgx/v5"
)

// CapabilityRoles are NOLOGIN groups. Provision separate login credentials as an
// offline administrator; never grant membership between these groups. Publisher
// owns non-destructive compaction today. Maintenance has preview/drain only.
type CapabilityRoles struct {
	Ingest, Broker, Reader, Publisher, Maintenance string
}

var capabilityPrefix = regexp.MustCompile(`^jsrole_[a-z0-9_]{1,32}$`)

// InitializeCapabilities installs a fresh, empty domain's role boundary once.
// It creates new roles, never adopts existing roles or rewrites live grants.
// The administrator must own both schemas and their tables. No credentials or
// authority ownership are handed to the service roles. Optional projection
// telemetry tables are intentionally not granted by this initial contract.
func InitializeCapabilities(ctx context.Context, s *Store, prefix string) (CapabilityRoles, error) {
	var empty CapabilityRoles
	if s == nil || !capabilityPrefix.MatchString(prefix) || !lakeSchema.MatchString(s.Binding) {
		return empty, ErrInvalid
	}
	r := CapabilityRoles{prefix + "_ingest", prefix + "_broker", prefix + "_reader", prefix + "_publisher", prefix + "_maintenance"}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	// Explicit offline installation; bound the locks as well as requiring empty
	// state. An ingestion transaction cannot race the emptiness check.
	if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout='5s'; LOCK TABLE "+s.ns+".tenants,"+s.ns+".reader_registrations IN ACCESS EXCLUSIVE MODE"); err != nil {
		return empty, err
	}
	var ready bool
	err = tx.QueryRowContext(ctx, `SELECT c.version=3 AND c.binding=$1 AND c.epoch=0 AND c.maintenance_token=''
AND g.version=1 AND g.binding=$1 AND g.drain_token=''
AND m.version=1 AND m.binding=$1 AND m.phase='idle'
AND NOT EXISTS(SELECT 1 FROM `+s.ns+`.tenants)
AND NOT EXISTS(SELECT 1 FROM `+s.ns+`.reader_registrations)
FROM `+s.ns+`.control c CROSS JOIN `+s.ns+`.reader_gate g CROSS JOIN `+s.ns+`.maintenance_completion m
WHERE c.id=1 AND g.id=1 AND m.id=1 FOR UPDATE OF c,g,m`, s.Binding).Scan(&ready)
	if err != nil {
		return empty, err
	}
	if !ready {
		return empty, ErrInvariant
	}
	// Reject foreign ownership instead of silently issuing ineffective GRANTs.
	err = tx.QueryRowContext(ctx, `SELECT count(*)=2 AND bool_and(nspowner=(SELECT oid FROM pg_roles WHERE rolname=current_user)) FROM pg_namespace WHERE nspname IN ($1,$2)`, s.ns, s.Binding).Scan(&ready)
	if err != nil {
		return empty, err
	}
	if !ready {
		return empty, ErrInvariant
	}
	err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ($1,$2) AND c.relowner<>(SELECT oid FROM pg_roles WHERE rolname=current_user))`, s.ns, s.Binding).Scan(&ready)
	if err != nil {
		return empty, err
	}
	if !ready {
		return empty, ErrInvariant
	}
	// Named pre-existing grantees/default grants would leave an untracked reader
	// route. Reject them; do not revoke someone else's permissions silently.
	err = tx.QueryRowContext(ctx, `SELECT
NOT EXISTS(SELECT 1 FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) a WHERE n.nspname IN ($1,$2) AND a.grantee NOT IN (0,n.nspowner))
AND NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(c.relacl) a WHERE n.nspname IN ($1,$2) AND a.grantee NOT IN (0,c.relowner))
AND NOT EXISTS(SELECT 1 FROM pg_attribute v JOIN pg_class c ON c.oid=v.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(v.attacl) a WHERE n.nspname IN ($1,$2) AND a.grantee NOT IN (0,c.relowner))
AND NOT EXISTS(SELECT 1 FROM pg_default_acl d LEFT JOIN pg_namespace n ON n.oid=d.defaclnamespace CROSS JOIN LATERAL aclexplode(d.defaclacl) a WHERE (n.nspname IN ($1,$2) AND a.grantee NOT IN (0,d.defaclrole)) OR (d.defaclnamespace=0 AND d.defaclrole=(SELECT oid FROM pg_roles WHERE rolname=current_user) AND d.defaclobjtype IN ('r','S') AND a.grantee<>d.defaclrole))`, s.ns, s.Binding).Scan(&ready)
	if err != nil {
		return empty, err
	}
	if !ready {
		return empty, ErrInvariant
	}
	quote := func(s string) string { return pgx.Identifier{s}.Sanitize() }
	ns, lake := quote(s.ns), quote(s.Binding)
	roles := []string{r.Ingest, r.Broker, r.Reader, r.Publisher, r.Maintenance}
	for _, role := range roles {
		if _, err = tx.ExecContext(ctx, "CREATE ROLE "+quote(role)+" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"); err != nil {
			return empty, err
		}
	}
	stmts := []string{
		"REVOKE ALL ON SCHEMA " + ns + "," + lake + " FROM PUBLIC",
		"REVOKE ALL ON ALL TABLES IN SCHEMA " + ns + "," + lake + " FROM PUBLIC",
		"REVOKE ALL ON ALL SEQUENCES IN SCHEMA " + ns + "," + lake + " FROM PUBLIC",
		"ALTER DEFAULT PRIVILEGES IN SCHEMA " + ns + "," + lake + " REVOKE ALL ON TABLES FROM PUBLIC",
		"ALTER DEFAULT PRIVILEGES IN SCHEMA " + ns + "," + lake + " REVOKE ALL ON SEQUENCES FROM PUBLIC",
	}
	for _, role := range roles {
		stmts = append(stmts, "GRANT USAGE ON SCHEMA "+ns+" TO "+quote(role), "GRANT SELECT ON "+ns+".control TO "+quote(role))
	}
	grant := func(priv, table, role string) {
		stmts = append(stmts, "GRANT "+priv+" ON "+ns+"."+table+" TO "+quote(role))
	}
	grant("SELECT, INSERT(tenant), UPDATE(accepted,pending_bytes,pending_batches)", "tenants", r.Ingest)
	grant("SELECT, INSERT, UPDATE", "heads", r.Ingest)
	grant("INSERT", "outbox", r.Ingest)
	grant("SELECT, INSERT", "retries", r.Ingest)
	grant("INSERT(tenant)", "publication_queue", r.Ingest)
	grant("SELECT, UPDATE(id)", "reader_gate", r.Broker) // Row lock, not drain mutation.
	grant("SELECT, INSERT, DELETE", "reader_registrations", r.Broker)
	grant("SELECT", "reader_gate", r.Reader)
	grant("SELECT", "reader_registrations", r.Reader)
	grant("SELECT, UPDATE(id,drain_token)", "reader_gate", r.Maintenance)
	grant("SELECT", "reader_registrations", r.Maintenance)
	grant("SELECT", "maintenance_completion", r.Maintenance)
	grant("UPDATE(epoch,maintenance_token)", "control", r.Publisher)
	grant("SELECT, UPDATE(published,snapshot,pending_bytes,pending_batches)", "tenants", r.Publisher)
	grant("SELECT, UPDATE(data,snapshot)", "heads", r.Publisher)
	grant("SELECT, DELETE", "outbox", r.Publisher)
	grant("SELECT, UPDATE, DELETE", "publication_queue", r.Publisher)
	grant("SELECT, UPDATE", "maintenance_completion", r.Publisher)
	for _, role := range []string{r.Reader, r.Publisher, r.Maintenance} {
		priv := "SELECT"
		if role == r.Publisher {
			priv = "SELECT, INSERT, UPDATE, DELETE"
		}
		stmts = append(stmts,
			"GRANT USAGE ON SCHEMA "+lake+" TO "+quote(role),
			"GRANT "+priv+" ON ALL TABLES IN SCHEMA "+lake+" TO "+quote(role),
			"ALTER DEFAULT PRIVILEGES IN SCHEMA "+lake+" GRANT "+priv+" ON TABLES TO "+quote(role))
	}
	stmts = append(stmts,
		"GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "+lake+" TO "+quote(r.Publisher),
		"ALTER DEFAULT PRIVILEGES IN SCHEMA "+lake+" GRANT USAGE, SELECT ON SEQUENCES TO "+quote(r.Publisher))
	for _, stmt := range stmts {
		if _, err = tx.ExecContext(ctx, stmt); err != nil {
			return empty, err
		}
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	return r, nil
}
