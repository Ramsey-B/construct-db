package fileplane

// Bounded online copy/catch-up. Targets remain private until verified activation.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strconv"

	"jsonstorage/internal/jsonprofile"
)

const domainMigrationSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_domain_migrations (
 id TEXT PRIMARY KEY, space TEXT NOT NULL REFERENCES qualification.file_query_spaces,
 source TEXT NOT NULL UNIQUE REFERENCES qualification.file_collection_domains,
 tenant TEXT NOT NULL, ownership TEXT NOT NULL, targets JSONB NOT NULL,
 phase TEXT NOT NULL DEFAULT 'copying' CHECK(phase IN ('copying','catching_up')),
 cursor TEXT NOT NULL DEFAULT '', worker_epoch BIGINT NOT NULL DEFAULT 0,
 pending JSONB, pending_reader TEXT, batches BIGINT NOT NULL DEFAULT 0,
 read_statement TEXT NOT NULL DEFAULT '', read_id TEXT NOT NULL DEFAULT '',
 FOREIGN KEY(source,pending_reader) REFERENCES qualification.file_reader_pins,
 CHECK((pending IS NULL)=(pending_reader IS NULL)),
 CHECK(pending IS NULL OR octet_length(pending::text)<=524288)
);
ALTER TABLE qualification.file_domain_migrations DROP CONSTRAINT IF EXISTS file_domain_migrations_phase_check;
ALTER TABLE qualification.file_domain_migrations ADD CONSTRAINT file_domain_migrations_phase_check CHECK(phase IN ('copying','catching_up','activated'));
ALTER TABLE qualification.file_domain_migrations ADD COLUMN IF NOT EXISTS activation JSONB;
ALTER TABLE qualification.file_domain_migrations ADD COLUMN IF NOT EXISTS compaction JSONB;
ALTER TABLE qualification.file_domain_migrations ADD COLUMN IF NOT EXISTS compactions BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS qualification.file_migration_rebuild_pins (
 migration TEXT PRIMARY KEY REFERENCES qualification.file_domain_migrations,
 namespace TEXT NOT NULL, reader TEXT NOT NULL,
 FOREIGN KEY(namespace,reader) REFERENCES qualification.file_reader_pins
);
CREATE TABLE IF NOT EXISTS qualification.file_migration_rebuild_queries (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, stage TEXT NOT NULL, step TEXT NOT NULL,
 statement TEXT NOT NULL, query_id TEXT NOT NULL DEFAULT '', done BOOLEAN NOT NULL DEFAULT false,
 update_count BIGINT, PRIMARY KEY(namespace,operation,stage,step)
);
CREATE INDEX IF NOT EXISTS file_migration_open_admissions ON qualification.file_collection_admissions(namespace) WHERE receipt IS NULL;
CREATE INDEX IF NOT EXISTS file_migration_open_intents ON qualification.file_intents(namespace) WHERE NOT closed;
CREATE TABLE IF NOT EXISTS qualification.file_domain_migration_targets (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_query_claims,
 migration TEXT NOT NULL REFERENCES qualification.file_domain_migrations,
 operation TEXT NOT NULL DEFAULT '', digest TEXT NOT NULL DEFAULT '', writer_epoch BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS qualification.file_domain_migration_dirty (
 migration TEXT NOT NULL REFERENCES qualification.file_domain_migrations,
 key_hash TEXT NOT NULL, revision BIGINT NOT NULL, PRIMARY KEY(migration,key_hash)
);
CREATE OR REPLACE FUNCTION qualification.file_migration_track_head() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND NEW.revision=OLD.revision AND NEW.content_hash=OLD.content_hash AND NEW.deleted=OLD.deleted THEN RETURN NEW; END IF;
 INSERT INTO qualification.file_domain_migration_dirty(migration,key_hash,revision)
 SELECT id,NEW.key_hash,NEW.revision FROM qualification.file_domain_migrations WHERE source=NEW.namespace AND phase<>'activated'
 ON CONFLICT(migration,key_hash) DO UPDATE SET revision=greatest(file_domain_migration_dirty.revision,excluded.revision);
 RETURN NEW;
END $$;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='qualification.file_collection_heads'::regclass AND tgname='file_migration_track_head') THEN
 CREATE TRIGGER file_migration_track_head AFTER INSERT OR UPDATE OF revision,content_hash,deleted ON qualification.file_collection_heads
 FOR EACH ROW EXECUTE FUNCTION qualification.file_migration_track_head();
 END IF;
END $$;
CREATE OR REPLACE FUNCTION qualification.file_migration_write_allowed(ns TEXT) RETURNS BOOLEAN LANGUAGE sql AS $$
 SELECT EXISTS(SELECT 1 FROM qualification.file_domain_migration_targets t
 JOIN qualification.file_domain_migrations j ON j.id=t.migration
 JOIN qualification.file_domains d ON d.namespace=t.namespace
 WHERE t.namespace=ns AND j.phase<>'activated' AND j.pending IS NOT NULL AND t.operation<>''
 AND j.id=current_setting('fileplane.migration',true)
 AND j.worker_epoch::text=current_setting('fileplane.migration_epoch',true)
 AND t.operation=current_setting('fileplane.migration_operation',true)
 AND t.digest=current_setting('fileplane.migration_digest',true)
 AND t.writer_epoch=d.epoch)
$$;`

var ErrMigration = errors.New("migration binding, state or budget mismatch")
var ErrMigrationBusy = errors.New("migration worker already running")
var ErrMigrationUncertain = errors.New("migration read outcome not proven terminal; retain source pin")

const migrationBatchRecords = 64
const migrationBatchBytes = 1 << 20

type migrationEntry struct {
	Hash string         `json:"hash"`
	Head CollectionHead `json:"head"`
}
type migrationTargetPlan struct {
	Namespace string            `json:"namespace"`
	Operation string            `json:"operation"`
	Base      map[string]string `json:"base"`
	Digest    string            `json:"digest"`
}
type migrationBatch struct {
	ID      string                `json:"id"`
	Source  RoutedPublication     `json:"source"`
	Entries []migrationEntry      `json:"entries"`
	Plans   []migrationTargetPlan `json:"plans,omitempty"`
}
type migrationJob struct {
	ID, Space, Source, Tenant, Ownership, Phase, Cursor, Reader, ReadSQL, ReadID string
	Epoch, Batches                                                               int64
	Targets                                                                      []QueryDomain
	Pending                                                                      *migrationBatch
	Compaction                                                                   *migrationRebuild
}
type migrationPermit struct {
	ID    string
	Epoch int64
}
type migrationPermitKey struct{}

func migrationTargets(parent QueryDomain, children []QueryDomain) ([]QueryDomain, error) {
	if len(children) != 2 {
		return nil, ErrMigration
	}
	ds := append([]QueryDomain(nil), children...)
	sort.Slice(ds, func(i, j int) bool { return ds[i].Lower < ds[j].Lower })
	if ds[0].Lower != parent.Lower || ds[1].Upper != parent.Upper || ds[0].Upper != ds[1].Lower || len(ds[0].Upper) != 64 {
		return nil, ErrMigration
	}
	for _, d := range ds {
		if !namespacePattern.MatchString(d.Namespace) || d.Namespace == parent.Namespace || d.Lower >= d.Upper {
			return nil, ErrMigration
		}
	}
	if ds[0].Namespace == ds[1].Namespace {
		return nil, ErrMigration
	}
	// Validate every boundary using the same complete-map validator.
	check := append([]QueryDomain(nil), ds...)
	check[0].Lower = zeroQueryKey
	check[1].Upper = "g"
	if _, err := validateQueryDomains(check); err != nil {
		return nil, ErrMigration
	}
	return ds, nil
}

const zeroQueryKey = "0000000000000000000000000000000000000000000000000000000000000000"

// Explicit enrollment; automatic size/latency selection and target provisioning
// are separate. Fresh pre-created targets must have identical scoped projections.
func (p *Plane) BeginDomainMigration(ctx context.Context, id, space, source string, children []QueryDomain) error {
	if (jsonprofile.Collection{TenantID: id, CollectionID: space}).Validate() != nil || len(id) > 128 || !namespacePattern.MatchString(source) || len(children) != 2 {
		return ErrMigration
	}
	for _, d := range children {
		if !namespacePattern.MatchString(d.Namespace) {
			return ErrMigration
		}
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	locks := []string{source}
	for _, d := range children {
		locks = append(locks, d.Namespace)
	}
	sort.Strings(locks)
	for _, ns := range locks {
		var epoch int64
		if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
			return err
		}
	}
	var tenant, ownership string
	if err = tx.QueryRowContext(ctx, `SELECT tenant,ownership FROM qualification.file_query_spaces WHERE space=$1 FOR UPDATE`, space).Scan(&tenant, &ownership); err != nil {
		return err
	}
	domains, digest, err := readQueryDomains(ctx, tx, space, tenant)
	if err != nil {
		return err
	}
	if digest != ownership || len(domains) >= querySpaceSources {
		return ErrMigration
	}
	var parent QueryDomain
	for _, d := range domains {
		if d.Namespace == source {
			parent = d
		}
	}
	if parent.Namespace == "" {
		return ErrMigration
	}
	ds, err := migrationTargets(parent, children)
	if err != nil {
		return err
	}
	// Registry and definitions are small, explicitly bounded enrollment metadata.
	definition := func(ns string) (map[string]string, error) {
		rows, e := tx.QueryContext(ctx, `SELECT c.tenant,c.collection,p.definition FROM qualification.file_collections c LEFT JOIN qualification.file_string_projections p USING(namespace,tenant,collection) WHERE c.namespace=$1 ORDER BY c.tenant,c.collection LIMIT 33`, ns)
		if e != nil {
			return nil, e
		}
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var t, c string
			var b []byte
			var d StringProjection
			if e = rows.Scan(&t, &c, &b); e != nil {
				return nil, e
			}
			if t != tenant || json.Unmarshal(b, &d) != nil || d.validate() != nil || d.Scope != (jsonprofile.Collection{TenantID: t, CollectionID: c}) {
				return nil, ErrMigration
			}
			out[c] = d.fingerprint()
		}
		if e = rows.Err(); e != nil {
			return nil, e
		}
		if len(out) == 0 || len(out) > 32 {
			return nil, ErrMigration
		}
		return out, nil
	}
	defs, err := definition(source)
	if err != nil {
		return err
	}
	for _, d := range ds {
		var used bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1) OR EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1) OR EXISTS(SELECT 1 FROM qualification.file_collection_heads WHERE namespace=$1) OR EXISTS(SELECT 1 FROM qualification.file_query_claims WHERE namespace=$1) OR NOT EXISTS(SELECT 1 FROM qualification.file_lifecycle_domains WHERE namespace=$1)`, d.Namespace).Scan(&used); err != nil {
			return err
		}
		if used {
			return ErrMigration
		}
		x, e := definition(d.Namespace)
		if e != nil {
			return e
		}
		if len(x) != len(defs) {
			return ErrMigration
		}
		for c, v := range defs {
			if x[c] != v {
				return ErrMigration
			}
			// Fresh targets have proven zero records, including collections that
			// receive no records on this side of the split. Future publications
			// invalidate these roots using the ordinary generation fence.
			if e = seedMigrationEmptyCatalog(ctx, tx, d.Namespace, tenant, c); e != nil {
				return e
			}
		}
	}
	data, _ := json.Marshal(ds)
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_domain_migrations(id,space,source,tenant,ownership,targets) VALUES($1,$2,$3,$4,$5,$6)`, id, space, source, tenant, ownership, data); err != nil {
		return err
	}
	for _, d := range ds {
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_claims VALUES($1,$2,$3,$4)`, d.Namespace, space, d.Lower, d.Upper); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_domain_migration_targets(namespace,migration) VALUES($1,$2)`, d.Namespace, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Called under the target domain lock in admission AND final head publication.
// Only the internal worker context and the exact durable operation can bypass
// the private target's missing current ownership membership.
func authorizeMigrationWrite(ctx context.Context, tx *sql.Tx, plan CollectionPlan) (bool, error) {
	var id, op, digest string
	var epoch, writer, owner int64
	err := tx.QueryRowContext(ctx, `SELECT j.id,j.worker_epoch,t.operation,t.digest,t.writer_epoch,d.epoch FROM qualification.file_domain_migration_targets t JOIN qualification.file_domain_migrations j ON j.id=t.migration JOIN qualification.file_domains d ON d.namespace=t.namespace WHERE t.namespace=$1 AND j.pending IS NOT NULL`, plan.Namespace).Scan(&id, &epoch, &op, &digest, &writer, &owner)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	permit, ok := ctx.Value(migrationPermitKey{}).(migrationPermit)
	h, e := plan.digest()
	if e != nil {
		return false, e
	}
	if !ok || permit.ID != id || permit.Epoch != epoch || plan.Operation != op || h != digest || writer != owner {
		return false, ErrCollectionAdmission
	}
	_, err = tx.ExecContext(ctx, `SELECT set_config('fileplane.migration',$1,true),set_config('fileplane.migration_epoch',$2,true),set_config('fileplane.migration_operation',$3,true),set_config('fileplane.migration_digest',$4,true)`, id, strconv.FormatInt(epoch, 10), op, digest)
	return true, err
}
