package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Default per-collection budgets, configurable through Admission.Configure.
const (
	MaxPendingRecords = 256
	MaxPendingBytes   = 2 * jsonprofile.MaxRecordBytes
	MaxReceiptRecords = 10000
)

var ErrBackpressure = errors.New("admission capacity exhausted")

var ErrBulkImportActive = errors.New("bulk import is publishing this collection")

// Admission owns mutations for freshly provisioned collections. All writes to
// enrolled collections must use this authority; importing preexisting heads and
// migrating the public API are not performed by this constructor.
type Admission struct {
	control                *sql.DB
	store                  *Store
	namespace              string
	mutationOwner          *queryOwner // Optional inherited, process-lifetime guard.
	publicationBatchWindow time.Duration
}

// Write omits expected revision: admission assigns it durably. New operations use
// a record-bound IssueOperation token. Retained legacy IDs support replay only.
// Receipt completion, not Submit success, acknowledges publication.
type Write struct {
	Key         jsonprofile.RecordKey
	OperationID string
	Delete      bool
	Raw         []byte
}

type Receipt struct {
	Revision        int64
	Complete        bool
	ExpiresAt       time.Time // Zero for legacy receipts, which are not automatically retired.
	PayloadRevision int64     // Physical lake revision; meaningful when Complete.
	Unchanged       bool      // Exact bytes/deletion state matched the preceding payload.
}

func NewAdmission(control *sql.DB, store *Store, namespace string) (*Admission, error) {
	if control == nil || store == nil || !identifier.MatchString(namespace) {
		return nil, errors.New("invalid admission configuration")
	}
	return &Admission{control: control, store: store, namespace: namespace}, nil
}

// WithPublicationBatchWindow bounds the first pending write's coalescing wait.
// Later arrivals never extend it; full batches flush promptly. Active retries
// keep their existing membership and backoff. Zero retains immediate scheduling.
// Configure before starting workers; scheduling intent is persisted in ready_at.
func (a *Admission) WithPublicationBatchWindow(window time.Duration) (*Admission, error) {
	if a == nil || window < 0 || window > time.Second || window%time.Millisecond != 0 {
		return nil, errors.New("publication batch window must be whole milliseconds between zero and one second")
	}
	out := *a
	out.publicationBatchWindow = window
	return &out, nil
}

// Init is explicit provisioning in a separate application control database, not
// a per-request migration and not a schema change to the REST catalog database.
func (a *Admission) Init(ctx context.Context) error {
	return a.initAdmission(ctx)
}

const admissionDDL = `CREATE SCHEMA IF NOT EXISTS lake_admission;
CREATE TABLE IF NOT EXISTS lake_admission.collections (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 pending INTEGER NOT NULL DEFAULT 0 CHECK(pending BETWEEN 0 AND 256),
 pending_bytes BIGINT NOT NULL DEFAULT 0 CHECK(pending_bytes BETWEEN 0 AND 16777216),
 receipts INTEGER NOT NULL DEFAULT 0 CHECK(receipts BETWEEN 0 AND 10000),
 next_batch BIGINT NOT NULL DEFAULT 1, active_batch BIGINT,
 attempt BIGINT NOT NULL DEFAULT 0, ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope)
);
CREATE INDEX IF NOT EXISTS lake_admission_ready ON lake_admission.collections(namespace,ready_at,scope) WHERE pending>0;
CREATE TABLE IF NOT EXISTS lake_admission.heads (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, record_hash TEXT NOT NULL, record_id TEXT NOT NULL,
 admitted_revision BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(namespace,scope,record_hash),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.receipts (
 seq BIGSERIAL UNIQUE, namespace TEXT NOT NULL, scope TEXT NOT NULL,
 record_hash TEXT NOT NULL, operation_hash TEXT NOT NULL, operation_id TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), deleted BOOLEAN NOT NULL,
 digest TEXT NOT NULL, raw_size INTEGER NOT NULL, input_size INTEGER NOT NULL,
 raw BYTEA, complete BOOLEAN NOT NULL DEFAULT false, batch BIGINT,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope,record_hash,operation_hash),
 FOREIGN KEY(namespace,scope,record_hash) REFERENCES lake_admission.heads(namespace,scope,record_hash),
 CHECK ((complete AND raw IS NULL) OR (NOT complete AND raw IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS lake_admission_pending ON lake_admission.receipts(namespace,scope,seq) WHERE NOT complete;
CREATE INDEX IF NOT EXISTS lake_admission_batch ON lake_admission.receipts(namespace,scope,batch) WHERE NOT complete;
CREATE TABLE IF NOT EXISTS lake_admission.bulk_imports (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 import_id TEXT NOT NULL, manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64),
 state TEXT NOT NULL CHECK(state IN ('publishing','published')),
 rows BIGINT NOT NULL CHECK(rows>0), raw_bytes BIGINT NOT NULL CHECK(raw_bytes>=0),
 segments INTEGER NOT NULL CHECK(segments>0), snapshot_id BIGINT NOT NULL DEFAULT 0 CHECK(snapshot_id>=0),
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.bulk_import_segments (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, path TEXT NOT NULL,
 digest TEXT NOT NULL CHECK(length(digest)=64), rows BIGINT NOT NULL CHECK(rows>0),
 state TEXT NOT NULL CHECK(state IN ('publishing','published')),
 snapshot_id BIGINT NOT NULL DEFAULT 0 CHECK(snapshot_id>=0), updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope,path),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.bulk_imports(namespace,scope)
);
`

func hashString(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func scopeKey(c jsonprofile.Collection) string {
	b, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	return hashString(string(b))
}

type admissionEntry struct {
	RecordHash    string    `json:"record_hash"`
	RecordID      string    `json:"record_id"`
	OperationHash string    `json:"operation_hash"`
	OperationID   string    `json:"operation_id"`
	Digest        string    `json:"digest"`
	Raw           []byte    `json:"raw"`
	Deleted       bool      `json:"deleted"`
	Revision      int64     `json:"revision"`
	Size          int       `json:"size"`
	ExpiresAt     time.Time `json:"expires_at"`
}

const entryColumns = `record_hash TEXT,record_id TEXT,operation_hash TEXT,operation_id TEXT,digest TEXT,raw TEXT,deleted BOOLEAN,revision BIGINT,size INTEGER,expires_at TIMESTAMPTZ`
const entrySet = `jsonb_to_recordset($3::jsonb) AS i(` + entryColumns + `)`
const receiptEntrySet = `ROWS FROM (jsonb_to_recordset($3::jsonb) AS (` + entryColumns + `)) WITH ORDINALITY AS i
 JOIN unnest($4::bytea[]) WITH ORDINALITY AS p(raw,ordinality) USING(ordinality)`

// Head/receipt lookups carry metadata only. Transmit payload bytes once, in the
// pending-receipt insert, rather than on every statement of the admission txn.
func encodeEntries(entries []admissionEntry) string {
	metadata := append([]admissionEntry(nil), entries...)
	for i := range metadata {
		metadata[i].Raw = nil
	}
	b, _ := json.Marshal(metadata)
	return string(b)
}

// Submit atomically admits a bounded, single-collection set, returning durable
// pending receipts. Within the token's retry window, repeated operations return
// their historical receipt even after later replacements/deletes. Expired tokens
// are rejected, never re-admitted. Changed content under the same ID conflicts.
// Fingerprints use SHA-256 and length/deletion binding; completed raw bodies are
// not retained in PostgreSQL. Publication performs exact-byte no-op comparison.
func (a *Admission) Submit(ctx context.Context, input []Write) ([]Receipt, error) {
	if len(input) == 0 || len(input) > MaxBatchRecords {
		return nil, ErrBatchLimit
	}
	mutations := make([]Mutation, len(input))
	for i, w := range input {
		mutations[i] = Mutation{Key: w.Key, OperationID: w.OperationID, Raw: w.Raw, Delete: w.Delete}
	}
	owned, err := a.store.ownBatch(mutations)
	if err != nil {
		return nil, err
	}
	if err = a.hydrateBulkHeads(ctx, owned); err != nil {
		return nil, err
	}
	// No clock grace is granted to validation. Retry at most twice and wait at
	// most one second, outside all control locks, only for authenticated future
	// issuance. Preserve the owned input/token; never retry an unknown commit or
	// mint a replacement token here. All existing expiry/watermark checks rerun.
	deadline := time.Now().Add(time.Second)
	for attempt := 0; ; attempt++ {
		result, err := a.submitOwned(ctx, owned)
		var behind *operationClockBehind
		if attempt == 2 || !errors.As(err, &behind) {
			return result, err
		}
		wait := behind.delay + time.Millisecond
		if wait > time.Until(deadline) {
			return nil, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (a *Admission) submitOwned(ctx context.Context, owned []Mutation) ([]Receipt, error) {
	c := owned[0].Key.Collection
	scope := scopeKey(c)
	entries := make([]admissionEntry, len(owned))
	for i, m := range owned {
		raw := m.Raw
		if raw == nil {
			raw = []byte{}
		}
		entries[i] = admissionEntry{RecordHash: hashString(m.Key.RecordID), RecordID: m.Key.RecordID, OperationHash: hashString(m.OperationID), OperationID: m.OperationID, Digest: hashString(string(raw)), Raw: raw, Deleted: m.Delete, Size: len(raw) + len(c.TenantID) + len(c.CollectionID) + len(m.Key.RecordID) + len(m.OperationID)}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, a.namespace, scope, c.TenantID, c.CollectionID)
	if err != nil {
		return nil, err
	}
	var tenant, collection string
	var pending, receiptCount int
	var pendingBytes int64
	err = tx.QueryRowContext(ctx, `SELECT tenant,collection,pending,pending_bytes,receipts FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&tenant, &collection, &pending, &pendingBytes, &receiptCount)
	if err != nil {
		return nil, err
	}
	if tenant != c.TenantID || collection != c.CollectionID {
		return nil, ErrEvidence
	}
	var bulkState string
	err = tx.QueryRowContext(ctx, `SELECT state FROM lake_admission.bulk_imports WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&bulkState)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if bulkState == "publishing" {
		return nil, ErrBulkImportActive
	}
	policy, err := a.policy(ctx, tx)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.record_hash,h.record_id,r.operation_id,r.digest,r.raw_size,r.deleted,r.revision,r.complete,r.expires_at,coalesce(r.payload_revision,0),coalesce(r.unchanged,false)
 FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash)
 JOIN `+entrySet+` ON i.record_hash=r.record_hash AND i.operation_hash=r.operation_hash
 WHERE r.namespace=$1 AND r.scope=$2`, a.namespace, scope, encodeEntries(entries))
	if err != nil {
		return nil, err
	}
	type prior struct {
		id, op, digest string
		size           int
		deleted        bool
		receipt        Receipt
	}
	known := map[string]prior{}
	for rows.Next() {
		var key string
		var p prior
		var expires sql.NullTime
		if err = rows.Scan(&key, &p.id, &p.op, &p.digest, &p.size, &p.deleted, &p.receipt.Revision, &p.receipt.Complete, &expires, &p.receipt.PayloadRevision, &p.receipt.Unchanged); err != nil {
			rows.Close()
			return nil, err
		}
		p.receipt.ExpiresAt = expires.Time
		known[key] = p
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	results := make([]Receipt, len(entries))
	fresh := make([]admissionEntry, 0, len(entries))
	var signed []Mutation
	var signedIndexes []int
	for i, e := range entries {
		p, exists := known[e.RecordHash]
		if !exists || !p.receipt.ExpiresAt.IsZero() {
			signed = append(signed, owned[i])
			signedIndexes = append(signedIndexes, i)
		}
	}
	expiries, err := a.batchTokenExpiries(policy, signed)
	if err != nil {
		return nil, err
	}
	for j, i := range signedIndexes {
		entries[i].ExpiresAt = expiries[j]
	}
	var addedBytes int64
	for i, e := range entries {
		p, exists := known[e.RecordHash]
		// Only retained legacy receipts may bypass the signed token contract.
		if !exists || !p.receipt.ExpiresAt.IsZero() {
			if exists && !e.ExpiresAt.Equal(p.receipt.ExpiresAt) {
				return nil, ErrEvidence
			}
		}
		if p, ok := known[e.RecordHash]; ok {
			if p.id != e.RecordID || p.op != e.OperationID || p.digest != e.Digest || p.size != len(e.Raw) || p.deleted != e.Deleted {
				return nil, ErrConflict
			}
			results[i] = p.receipt
		} else {
			fresh = append(fresh, e)
			addedBytes += int64(e.Size)
		}
	}
	if len(fresh) > 0 && (int64(pending)+int64(len(fresh)) > int64(policy.PendingRecords) || pendingBytes+addedBytes > policy.PendingBytes || int64(receiptCount)+int64(len(fresh)) > int64(policy.Receipts)) {
		return nil, ErrBackpressure
	}
	if len(fresh) > 0 {
		wire := encodeEntries(fresh)
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.heads(namespace,scope,record_hash,record_id) SELECT $1,$2,i.record_hash,i.record_id FROM `+entrySet+` ON CONFLICT DO NOTHING`, a.namespace, scope, wire)
		if err != nil {
			return nil, err
		}
		rows, err = tx.QueryContext(ctx, `SELECT h.record_hash,h.record_id,h.admitted_revision FROM lake_admission.heads h JOIN `+entrySet+` ON i.record_hash=h.record_hash WHERE h.namespace=$1 AND h.scope=$2`, a.namespace, scope, wire)
		if err != nil {
			return nil, err
		}
		revisions := map[string]int64{}
		ids := map[string]string{}
		for rows.Next() {
			var key, id string
			var rev int64
			if err = rows.Scan(&key, &id, &rev); err != nil {
				rows.Close()
				return nil, err
			}
			revisions[key] = rev
			ids[key] = id
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		for i := range fresh {
			e := &fresh[i]
			rev, ok := revisions[e.RecordHash]
			if !ok || ids[e.RecordHash] != e.RecordID || rev == math.MaxInt64 {
				return nil, ErrEvidence
			}
			e.Revision = rev + 1
			revisions[e.RecordHash] = e.Revision
		}
		wire = encodeEntries(fresh)
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.heads h SET admitted_revision=i.revision FROM `+entrySet+` WHERE h.namespace=$1 AND h.scope=$2 AND h.record_hash=i.record_hash`, a.namespace, scope, wire)
		if err != nil {
			return nil, err
		}
		// Send raw bytes as a binary parameter separate from the small JSON
		// metadata. Parsing base64 payloads as JSONB multiplies memory in
		// PostgreSQL and can exhaust the control process for a single record.
		payload := make([][]byte, len(fresh))
		for i := range fresh {
			payload[i] = fresh[i].Raw
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.receipts(namespace,scope,record_hash,operation_hash,operation_id,revision,deleted,digest,raw_size,input_size,raw,expires_at)
 SELECT $1,$2,i.record_hash,i.operation_hash,i.operation_id,i.revision,i.deleted,i.digest,octet_length(p.raw),i.size,p.raw,i.expires_at FROM `+receiptEntrySet, a.namespace, scope, wire, payload)
		if err != nil {
			return nil, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET
ready_at=CASE
 WHEN $5>0 AND active_batch IS NULL AND (pending+$3>=$6 OR pending_bytes+$4>=$7)
 THEN LEAST(ready_at,clock_timestamp())
 WHEN $5>0 AND active_batch IS NULL AND pending=0
 THEN GREATEST(ready_at,clock_timestamp()+($5 * interval '1 millisecond'))
 ELSE ready_at END,
pending=pending+$3,pending_bytes=pending_bytes+$4,receipts=receipts+$3
WHERE namespace=$1 AND scope=$2`, a.namespace, scope, len(fresh), addedBytes,
			a.publicationBatchWindow.Milliseconds(), MaxBatchRecords, MaxBatchInputBytes)
		if err != nil {
			return nil, err
		}
		for i, e := range entries {
			if _, ok := known[e.RecordHash]; !ok {
				results[i] = Receipt{Revision: revisions[e.RecordHash], ExpiresAt: e.ExpiresAt}
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, fmt.Errorf("admission outcome unknown; retry identical operation IDs: %w", err)
	}
	return results, nil
}

// Receipt returns retained evidence even after token expiry (in particular for
// accepted pending work). Once retired, lookup returns ErrExpired, not NotFound.
func (a *Admission) Receipt(ctx context.Context, key jsonprofile.RecordKey, operationID string) (Receipt, error) {
	if err := a.store.validate(Mutation{Key: key, OperationID: operationID, Delete: true}); err != nil {
		return Receipt{}, err
	}
	var r Receipt
	var expires sql.NullTime
	var tenant, col, id, op string
	err := a.control.QueryRowContext(ctx, `SELECT c.tenant,c.collection,h.record_id,r.operation_id,r.revision,r.complete,r.expires_at,coalesce(r.payload_revision,0),coalesce(r.unchanged,false) FROM lake_admission.receipts r
 JOIN lake_admission.collections c USING(namespace,scope) JOIN lake_admission.heads h USING(namespace,scope,record_hash)
 WHERE r.namespace=$1 AND r.scope=$2 AND r.record_hash=$3 AND r.operation_hash=$4`, a.namespace, scopeKey(key.Collection), hashString(key.RecordID), hashString(operationID)).Scan(&tenant, &col, &id, &op, &r.Revision, &r.Complete, &expires, &r.PayloadRevision, &r.Unchanged)
	if errors.Is(err, sql.ErrNoRows) {
		p, e := a.policy(ctx, a.control)
		if e != nil {
			return Receipt{}, e
		}
		if _, e = a.tokenExpiry(p, key, operationID); e != nil {
			return Receipt{}, e
		}
		return Receipt{}, ErrNotFound
	}
	if err != nil {
		return Receipt{}, err
	}
	if tenant != key.TenantID || col != key.CollectionID || id != key.RecordID || op != operationID {
		return Receipt{}, ErrEvidence
	}
	r.ExpiresAt = expires.Time
	return r, nil
}
