package ingest

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Progress is the small control state for one integration collection: the
// opaque read cursor and the operation token for each admitted body. Record
// bytes stay in admission. A value is safe to reopen from the same database
// after the process is gone.
type Progress struct {
	db        *sql.DB
	namespace string
	spec      Spec
}

var progressNamespace = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

const maxCursorBytes = 64 << 10

// NewProgress binds one namespace and one collection. Call Init once before use.
func NewProgress(db *sql.DB, namespace string, spec Spec) (*Progress, error) {
	if db == nil || !progressNamespace.MatchString(namespace) || !progressID(spec.IntegrationID) || !progressID(spec.TenantID) || !progressID(spec.CollectionID) {
		return nil, errors.New("invalid ingest progress")
	}
	return &Progress{db: db, namespace: namespace, spec: spec}, nil
}

// Cursor is the checkpoint half of this store.
func (p *Progress) Cursor() Checkpoints { return cursorStore{p} }

// Operations is the token half of this store.
func (p *Progress) Operations() Tokens { return tokenStore{p} }

type cursorStore struct{ p *Progress }

func (s cursorStore) Get(ctx context.Context, partition string) (string, bool, error) {
	return s.p.Get(ctx, partition)
}

func (s cursorStore) Put(ctx context.Context, partition, state string) error {
	return s.p.Put(ctx, partition, state)
}

type tokenStore struct{ p *Progress }

func (s tokenStore) Get(ctx context.Context, key TokenKey) (string, bool, error) {
	return s.p.GetToken(ctx, key)
}

func (s tokenStore) Put(ctx context.Context, key TokenKey, operationID string) error {
	return s.p.PutToken(ctx, key, operationID)
}

// Init creates the ingest control tables. It does not change admission.
func (p *Progress) Init(ctx context.Context) error {
	if p == nil || p.db == nil {
		return errors.New("invalid ingest progress")
	}
	return EnsureSchema(ctx, p.db)
}

// EnsureSchema creates the cursor, token, connection and secret tables.
func EnsureSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("invalid ingest progress")
	}
	_, err := db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS lake_ingest;
CREATE TABLE IF NOT EXISTS lake_ingest.checkpoints (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, state TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, integration, tenant, collection, partition));
CREATE TABLE IF NOT EXISTS lake_ingest.tokens (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, record_id TEXT NOT NULL, digest TEXT NOT NULL, deleted BOOLEAN NOT NULL,
 operation_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, integration, tenant, collection, partition, record_id, digest, deleted));
CREATE TABLE IF NOT EXISTS lake_ingest.connections (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, connection_id TEXT NOT NULL,
 integration TEXT NOT NULL, collection TEXT NOT NULL, base_url TEXT NOT NULL, path TEXT NOT NULL,
 page_size INTEGER NOT NULL, id_field TEXT NOT NULL, allow_private BOOLEAN NOT NULL DEFAULT false,
 host_scope TEXT NOT NULL DEFAULT '',
 rate_limit BIGINT NOT NULL DEFAULT 0, rate_window_ms BIGINT NOT NULL DEFAULT 0,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, tenant, connection_id));
ALTER TABLE lake_ingest.connections ADD COLUMN IF NOT EXISTS allow_private BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE lake_ingest.connections ADD COLUMN IF NOT EXISTS host_scope TEXT NOT NULL DEFAULT '';
ALTER TABLE lake_ingest.connections ADD COLUMN IF NOT EXISTS rate_limit BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_ingest.connections ADD COLUMN IF NOT EXISTS rate_window_ms BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS lake_ingest.pauses (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, not_before TIMESTAMPTZ NOT NULL,
 PRIMARY KEY (namespace, scope));
CREATE TABLE IF NOT EXISTS lake_ingest.budgets (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, window_start TIMESTAMPTZ NOT NULL, used BIGINT NOT NULL,
 interactive_used BIGINT NOT NULL DEFAULT 0, sync_used BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY (namespace, scope));
ALTER TABLE lake_ingest.budgets ADD COLUMN IF NOT EXISTS interactive_used BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_ingest.budgets ADD COLUMN IF NOT EXISTS sync_used BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS lake_ingest.learned (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, rate_limit BIGINT NOT NULL, rate_window_ms BIGINT NOT NULL,
 successes BIGINT NOT NULL, cuts BIGINT NOT NULL, last_status INTEGER NOT NULL,
 PRIMARY KEY (namespace, scope));
CREATE TABLE IF NOT EXISTS lake_ingest.tenant_keys (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, nonce BYTEA NOT NULL, wrapped BYTEA NOT NULL,
 PRIMARY KEY (namespace, tenant));
CREATE TABLE IF NOT EXISTS lake_ingest.secrets (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, connection_id TEXT NOT NULL,
 nonce BYTEA NOT NULL, ciphertext BYTEA NOT NULL, last4 TEXT NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, tenant, connection_id));
CREATE TABLE IF NOT EXISTS lake_ingest.quarantine (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, record_key TEXT NOT NULL, digest TEXT NOT NULL, reason TEXT NOT NULL,
 size BIGINT NOT NULL, object_key TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, integration, tenant, collection, partition, record_key, digest));
CREATE TABLE IF NOT EXISTS lake_ingest.listings (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, seen BIGINT NOT NULL, written BIGINT NOT NULL, deleted BIGINT NOT NULL,
 quarantined BIGINT NOT NULL, source_total BIGINT, full_listing BOOLEAN NOT NULL, restart BOOLEAN NOT NULL,
 status TEXT NOT NULL, unexplained BIGINT NOT NULL, started_at TIMESTAMPTZ,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, integration, tenant, collection, partition));
ALTER TABLE lake_ingest.listings ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;
CREATE TABLE IF NOT EXISTS lake_ingest.seen (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, record_id TEXT NOT NULL,
 PRIMARY KEY (namespace, integration, tenant, collection, partition, record_id));
CREATE TABLE IF NOT EXISTS lake_ingest.owned (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 record_id TEXT NOT NULL, partition TEXT NOT NULL, touched_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY (namespace, integration, tenant, collection, record_id));
CREATE TABLE IF NOT EXISTS lake_ingest.incidents (
 namespace TEXT NOT NULL, integration TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 partition TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (namespace, integration, tenant, collection, partition, kind));
CREATE TABLE IF NOT EXISTS lake_ingest.queue (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, connection_id TEXT NOT NULL,
 wait_ms BIGINT NOT NULL, lease_ms BIGINT NOT NULL, next_due TIMESTAMPTZ NOT NULL,
 lease_id TEXT, lease_expires TIMESTAMPTZ, finished_at TIMESTAMPTZ,
 memory_class TEXT NOT NULL DEFAULT 'small', reserved_bytes BIGINT NOT NULL DEFAULT 67108864,
 PRIMARY KEY (namespace, tenant, connection_id));
ALTER TABLE lake_ingest.queue ADD COLUMN IF NOT EXISTS memory_class TEXT NOT NULL DEFAULT 'small';
ALTER TABLE lake_ingest.queue ADD COLUMN IF NOT EXISTS reserved_bytes BIGINT NOT NULL DEFAULT 67108864;
CREATE TABLE IF NOT EXISTS lake_ingest.fairness (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, deficit BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY (namespace, tenant));`)
	return err
}

func (p *Progress) Get(ctx context.Context, partition string) (string, bool, error) {
	if !progressID(partition) {
		return "", false, errors.New("invalid checkpoint partition")
	}
	var state string
	err := p.db.QueryRowContext(ctx, `SELECT state FROM lake_ingest.checkpoints
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return state, true, nil
}

func validCheckpoint(state string) error {
	if state == "" || len(state) > maxCursorBytes || strings.ContainsRune(state, 0) || !utf8.ValidString(state) {
		return errors.New("invalid checkpoint")
	}
	return nil
}

func (p *Progress) Put(ctx context.Context, partition, state string) error {
	if !progressID(partition) || validCheckpoint(state) != nil {
		return errors.New("invalid checkpoint")
	}
	_, err := p.db.ExecContext(ctx, `INSERT INTO lake_ingest.checkpoints
(namespace, integration, tenant, collection, partition, state) VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT (namespace, integration, tenant, collection, partition)
DO UPDATE SET state=EXCLUDED.state, updated_at=clock_timestamp()`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, state)
	return err
}

func (p *Progress) GetToken(ctx context.Context, key TokenKey) (string, bool, error) {
	if err := p.sameCollection(key); err != nil {
		return "", false, err
	}
	if !tokenKey(key) {
		return "", false, errors.New("invalid operation token")
	}
	var op string
	err := p.db.QueryRowContext(ctx, `SELECT operation_id FROM lake_ingest.tokens
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5
AND record_id=$6 AND digest=$7 AND deleted=$8`,
		p.namespace, key.Integration, key.Tenant, key.Collection, key.Partition, key.RecordID, key.Digest, key.Deleted).Scan(&op)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return op, err == nil, err
}

func (p *Progress) PutToken(ctx context.Context, key TokenKey, operationID string) error {
	if err := p.sameCollection(key); err != nil {
		return err
	}
	if !tokenKey(key) || !progressID(operationID) {
		return errors.New("invalid operation token")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fence(ctx, tx, p.namespace); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.tokens
(namespace, integration, tenant, collection, partition, record_id, digest, deleted, operation_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
		p.namespace, key.Integration, key.Tenant, key.Collection, key.Partition, key.RecordID, key.Digest, key.Deleted, operationID); err != nil {
		return err
	}
	var stored string
	if err = tx.QueryRowContext(ctx, `SELECT operation_id FROM lake_ingest.tokens
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5
AND record_id=$6 AND digest=$7 AND deleted=$8`,
		p.namespace, key.Integration, key.Tenant, key.Collection, key.Partition, key.RecordID, key.Digest, key.Deleted).Scan(&stored); err != nil {
		return err
	}
	if stored != operationID {
		return errors.New("operation token already recorded")
	}
	return tx.Commit()
}

func (p *Progress) sameCollection(key TokenKey) error {
	if p == nil || key.Integration != p.spec.IntegrationID || key.Tenant != p.spec.TenantID || key.Collection != p.spec.CollectionID {
		return errors.New("token is for another collection")
	}
	return nil
}

func progressID(s string) bool {
	return s != "" && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func tokenKey(key TokenKey) bool {
	if !progressID(key.Partition) || !progressID(key.RecordID) || len(key.Digest) != 64 {
		return false
	}
	for _, c := range key.Digest {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
