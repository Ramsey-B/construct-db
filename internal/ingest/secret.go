package ingest

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"
)

// Connection is one source stream. The secret is stored separately and is not
// part of this value.
type Connection struct {
	ID            string
	TenantID      string
	IntegrationID string
	CollectionID  string
	BaseURL       string
	Path          string
	PageSize      int
	IDField       string
	AllowPrivate  bool
	RateLimit     int64
	RateWindow    time.Duration
}

// SecretInfo is what a caller may show. It does not include the secret.
type SecretInfo struct {
	Last4 string
}

// Directory is the connection and secret control state for one namespace.
type Directory struct {
	db        *sql.DB
	namespace string
}

// NewDirectory binds one namespace. Call Init once before use.
func NewDirectory(db *sql.DB, namespace string) (*Directory, error) {
	if db == nil || !progressNamespace.MatchString(namespace) {
		return nil, errors.New("invalid ingest directory")
	}
	return &Directory{db: db, namespace: namespace}, nil
}

func (d *Directory) Init(ctx context.Context) error { return EnsureSchema(ctx, d.db) }

func (d *Directory) PutConnection(ctx context.Context, c Connection) error {
	if err := c.validate(); err != nil {
		return err
	}
	parsed, err := url.Parse(c.BaseURL)
	if err != nil {
		return errors.New("invalid connection")
	}
	_, err = d.db.ExecContext(ctx, `INSERT INTO lake_ingest.connections
(namespace, tenant, connection_id, integration, collection, base_url, path, page_size, id_field, allow_private, host_scope, rate_limit, rate_window_ms)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
ON CONFLICT (namespace, tenant, connection_id) DO UPDATE SET
integration=EXCLUDED.integration, collection=EXCLUDED.collection, base_url=EXCLUDED.base_url,
path=EXCLUDED.path, page_size=EXCLUDED.page_size, id_field=EXCLUDED.id_field,
allow_private=EXCLUDED.allow_private, host_scope=EXCLUDED.host_scope,
rate_limit=EXCLUDED.rate_limit, rate_window_ms=EXCLUDED.rate_window_ms`,
		d.namespace, c.TenantID, c.ID, c.IntegrationID, c.CollectionID, c.BaseURL, c.Path, c.PageSize, c.IDField, c.AllowPrivate, hostScope(parsed), c.RateLimit, c.RateWindow.Milliseconds())
	return err
}

func (d *Directory) Connection(ctx context.Context, tenant, id string) (Connection, error) {
	var c Connection
	var windowMS int64
	err := d.db.QueryRowContext(ctx, `SELECT connection_id, tenant, integration, collection, base_url, path, page_size, id_field, allow_private, rate_limit, rate_window_ms
FROM lake_ingest.connections WHERE namespace=$1 AND tenant=$2 AND connection_id=$3`, d.namespace, tenant, id).Scan(
		&c.ID, &c.TenantID, &c.IntegrationID, &c.CollectionID, &c.BaseURL, &c.Path, &c.PageSize, &c.IDField, &c.AllowPrivate, &c.RateLimit, &windowMS)
	c.RateWindow = time.Duration(windowMS) * time.Millisecond
	if errors.Is(err, sql.ErrNoRows) {
		return Connection{}, errors.New("connection not found")
	}
	return c, err
}

// PutSecret encrypts the secret under the tenant's data key. The data key is
// wrapped by the master key. The connection and tenant are bound into the
// ciphertext, so it cannot be opened for a different connection.
func (d *Directory) PutSecret(ctx context.Context, tenant, connectionID string, masterKey, secret []byte) error {
	if len(secret) < 8 || len(secret) > 4096 || strings.ContainsRune(string(secret), 0) {
		return errors.New("invalid connection secret")
	}
	var found bool
	if err := d.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_ingest.connections WHERE namespace=$1 AND tenant=$2 AND connection_id=$3)`, d.namespace, tenant, connectionID).Scan(&found); err != nil {
		return err
	}
	if !found {
		return errors.New("connection not found")
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	dataKey, err := tenantKey(ctx, tx, d.namespace, tenant, masterKey)
	if err != nil {
		return err
	}
	defer wipe(dataKey)
	nonce, boxed, err := seal(dataKey, secret, secretAAD(d.namespace, tenant, connectionID))
	if err != nil {
		return err
	}
	last4 := string(secret[len(secret)-4:])
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.secrets
(namespace, tenant, connection_id, nonce, ciphertext, last4) VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT (namespace, tenant, connection_id) DO UPDATE SET
nonce=EXCLUDED.nonce, ciphertext=EXCLUDED.ciphertext, last4=EXCLUDED.last4, updated_at=clock_timestamp()`,
		d.namespace, tenant, connectionID, nonce, boxed, last4)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (d *Directory) SecretInfo(ctx context.Context, tenant, connectionID string) (SecretInfo, error) {
	var info SecretInfo
	err := d.db.QueryRowContext(ctx, `SELECT last4 FROM lake_ingest.secrets WHERE namespace=$1 AND tenant=$2 AND connection_id=$3`, d.namespace, tenant, connectionID).Scan(&info.Last4)
	if errors.Is(err, sql.ErrNoRows) {
		return SecretInfo{}, errors.New("connection secret not found")
	}
	return info, err
}

// OpenSecret returns the secret bytes. The caller wipes them after copying
// them into the request.
func (d *Directory) OpenSecret(ctx context.Context, tenant, connectionID string, masterKey []byte) ([]byte, error) {
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	dataKey, err := tenantKey(ctx, tx, d.namespace, tenant, masterKey)
	if err != nil {
		return nil, err
	}
	defer wipe(dataKey)
	var nonce, boxed []byte
	err = tx.QueryRowContext(ctx, `SELECT nonce, ciphertext FROM lake_ingest.secrets WHERE namespace=$1 AND tenant=$2 AND connection_id=$3`, d.namespace, tenant, connectionID).Scan(&nonce, &boxed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errors.New("connection secret not found")
	}
	if err != nil {
		return nil, err
	}
	plain, err := openBox(dataKey, nonce, boxed, secretAAD(d.namespace, tenant, connectionID))
	if err != nil {
		return nil, errors.New("secret cannot be opened")
	}
	return plain, nil
}

func (c Connection) validate() error {
	if !progressID(c.ID) || !progressID(c.TenantID) || !progressID(c.IntegrationID) || !progressID(c.CollectionID) || !progressID(c.IDField) || !strings.HasPrefix(c.Path, "/") {
		return errors.New("invalid connection")
	}
	u, err := url.ParseRequestURI(c.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("invalid connection")
	}
	if c.PageSize < 1 || c.PageSize > 999 {
		return errors.New("invalid connection")
	}
	if (c.RateLimit != 0 || c.RateWindow != 0) && (c.RateLimit < 1 || c.RateLimit > 1_000_000 || c.RateWindow < time.Second || c.RateWindow > 7*24*time.Hour) {
		return errors.New("invalid connection")
	}
	return nil
}

func tenantKey(ctx context.Context, tx *sql.Tx, namespace, tenant string, masterKey []byte) ([]byte, error) {
	if len(masterKey) != 32 {
		return nil, errors.New("invalid master key")
	}
	var nonce, wrapped []byte
	err := tx.QueryRowContext(ctx, `SELECT nonce, wrapped FROM lake_ingest.tenant_keys WHERE namespace=$1 AND tenant=$2`, namespace, tenant).Scan(&nonce, &wrapped)
	if err == nil {
		plain, err := openBox(masterKey, nonce, wrapped, []byte(namespace+"\n"+tenant))
		if err != nil {
			return nil, errors.New("secret cannot be opened")
		}
		return plain, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err = io.ReadFull(rand.Reader, key); err != nil {
		return nil, err
	}
	nonce, wrapped, err = seal(masterKey, key, []byte(namespace+"\n"+tenant))
	if err != nil {
		wipe(key)
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.tenant_keys(namespace, tenant, nonce, wrapped) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, namespace, tenant, nonce, wrapped); err != nil {
		wipe(key)
		return nil, err
	}
	var storedNonce, stored []byte
	if err = tx.QueryRowContext(ctx, `SELECT nonce, wrapped FROM lake_ingest.tenant_keys WHERE namespace=$1 AND tenant=$2`, namespace, tenant).Scan(&storedNonce, &stored); err != nil {
		wipe(key)
		return nil, err
	}
	if string(storedNonce) == string(nonce) {
		return key, nil
	}
	wipe(key)
	plain, err := openBox(masterKey, storedNonce, stored, []byte(namespace+"\n"+tenant))
	if err != nil {
		return nil, errors.New("secret cannot be opened")
	}
	return plain, nil
}

func secretAAD(namespace, tenant, connectionID string) []byte {
	return []byte(namespace + "\n" + tenant + "\n" + connectionID)
}

func seal(key, plaintext, aad []byte) (nonce, ciphertext []byte, err error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}
	nonce = make([]byte, gcm.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, err
	}
	return nonce, gcm.Seal(nil, nonce, plaintext, aad), nil
}

func openBox(key, nonce, ciphertext, aad []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	plain, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, err
	}
	return plain, nil
}

func wipe(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
