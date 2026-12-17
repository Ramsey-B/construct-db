// Package authority implements the isolated PostgreSQL write/publication slice.
// It is not wired to the v1 API. A namespace is one bounded ownership domain.
package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/records"
)

var (
	ErrInvalid            = errors.New("invalid write request")
	ErrRevision           = errors.New("revision conflict")
	ErrRetry              = errors.New("idempotency conflict")
	ErrCapacity           = errors.New("pending publication capacity exceeded")
	ErrInvariant          = errors.New("publication invariant violated")
	ErrFenced             = errors.New("publisher ownership superseded")
	ErrMaintenanceBlocked = errors.New("unresolved maintenance blocks publisher ownership")
	ErrNotFound           = errors.New("record not found")
	ErrReadConflict       = errors.New("record changed repeatedly during point read")
)

type Limits struct {
	PendingBytes   int64
	PendingBatches int64
}

func DefaultLimits() Limits { return Limits{64 << 20, 1024} }

type Item struct {
	RecordID string `json:"record_id"`
	Revision int64  `json:"revision"`
	Status   string `json:"status"`
	Hash     string `json:"hash"`
}
type Receipt struct {
	Tenant  string `json:"tenant"`
	Token   int64  `json:"write_token"`
	Results []Item `json:"results"`
}
type Change struct {
	ID               string `json:"id"`
	Revision         int64  `json:"revision"`
	Hash             string `json:"hash"`
	Data             string `json:"data"`
	Metadata         string `json:"metadata"`
	Deleted          bool   `json:"deleted"`
	SourceObservedAt string `json:"source_observed_at"`
}
type Batch struct {
	Tenant   string   `json:"tenant"`
	Sequence int64    `json:"sequence"`
	Changes  []Change `json:"changes"`
	Hash     string   `json:"-"`
}
type Head struct {
	Change
	DataResident bool
	Snapshot     int64
}
type Status struct{ Accepted, Published, Snapshot, PendingBytes, PendingBatches int64 }

// Hooks are synchronous instrumentation for qualification. Never set/change them
// concurrently with operations. The service API must not expose these callbacks.
type Store struct {
	db      *sql.DB
	ns      string
	Binding string
	limits  Limits
	Observe func(string)
}

var namespace = regexp.MustCompile(`^authority_[a-z0-9_]{1,48}$`)

// Create is an explicit one-time migration, never an application startup fallback.
// Existing namespaces fail rather than reconstructing missing authoritative state.
func Create(ctx context.Context, db *sql.DB, ns, binding string, limits Limits) (*Store, error) {
	s, err := configure(db, ns, binding, limits)
	if err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	ddl := `CREATE SCHEMA ` + ns + `;
CREATE TABLE ` + ns + `.control (id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL, binding TEXT NOT NULL, epoch BIGINT NOT NULL CHECK(epoch>=0), maintenance_token TEXT NOT NULL DEFAULT '');
CREATE TABLE ` + ns + `.tenants (tenant TEXT PRIMARY KEY, accepted BIGINT NOT NULL DEFAULT 0, published BIGINT NOT NULL DEFAULT 0, snapshot BIGINT NOT NULL DEFAULT 0, pending_bytes BIGINT NOT NULL DEFAULT 0 CHECK(pending_bytes>=0), pending_batches BIGINT NOT NULL DEFAULT 0 CHECK(pending_batches>=0), CHECK(published<=accepted));
CREATE TABLE ` + ns + `.heads (tenant TEXT NOT NULL REFERENCES ` + ns + `.tenants, id TEXT NOT NULL, revision BIGINT NOT NULL, hash TEXT NOT NULL, data TEXT, metadata TEXT NOT NULL, deleted BOOLEAN NOT NULL, source_observed_at TEXT NOT NULL, snapshot BIGINT, PRIMARY KEY(tenant,id));
CREATE TABLE ` + ns + `.outbox (tenant TEXT NOT NULL REFERENCES ` + ns + `.tenants, sequence BIGINT NOT NULL, body BYTEA NOT NULL, hash TEXT NOT NULL, bytes BIGINT NOT NULL CHECK(bytes=octet_length(body)), PRIMARY KEY(tenant,sequence));
CREATE TABLE ` + ns + `.retries (tenant TEXT NOT NULL REFERENCES ` + ns + `.tenants, key TEXT NOT NULL, hash TEXT NOT NULL, result BYTEA NOT NULL, PRIMARY KEY(tenant,key));`
	ddl += queueDDL(ns)
	if _, err = tx.ExecContext(ctx, ddl); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+ns+".control(id,version,binding,epoch) VALUES (1,3,$1,0)", binding); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return s, nil
}

func configure(db *sql.DB, ns, binding string, limits Limits) (*Store, error) {
	if db == nil || !namespace.MatchString(ns) || !validID(binding) || limits.PendingBytes <= 0 || limits.PendingBatches <= 0 {
		return nil, ErrInvalid
	}
	return &Store{db: db, ns: ns, Binding: binding, limits: limits}, nil
}

func Open(ctx context.Context, db *sql.DB, ns, binding string, limits Limits) (*Store, error) {
	s, err := configure(db, ns, binding, limits)
	if err != nil {
		return nil, err
	}
	var version int
	var got string
	if err = db.QueryRowContext(ctx, "SELECT version,binding FROM "+ns+".control WHERE id=1").Scan(&version, &got); err != nil {
		return nil, err
	}
	if version != 3 || got != binding {
		return nil, ErrInvariant
	}
	return s, nil
}

func validID(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 2048 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func normalize(tenant string, inputs []records.Input, deleting bool, key string) ([]records.Input, string, error) {
	if !validID(tenant) || (key != "" && !validID(key)) || len(inputs) == 0 || len(inputs) > records.MaxBatch {
		return nil, "", ErrInvalid
	}
	// Bound aggregate input BEFORE canonicalizing/marshaling a caller-supplied
	// slice. This internal interface does not have an HTTP body's size guard.
	rawBytes := len(tenant) + len(key)
	for _, in := range inputs {
		for _, n := range []int{len(in.RecordID), len(in.Data), len(in.Metadata), len(in.SourceObservedAt)} {
			if n > (8<<20)-rawBytes {
				return nil, "", ErrInvalid
			}
			rawBytes += n
		}
	}
	inputs = append([]records.Input(nil), inputs...)
	seen := map[string]bool{}
	for i := range inputs {
		in := &inputs[i]
		if !validID(in.RecordID) || seen[in.RecordID] || (in.ExpectedRevision != nil && *in.ExpectedRevision < 0) {
			return nil, "", ErrInvalid
		}
		seen[in.RecordID] = true
		if in.ExpectedRevision != nil {
			v := *in.ExpectedRevision
			in.ExpectedRevision = &v
		}
		if deleting {
			if len(in.Data) > 0 || len(in.Metadata) > 0 || in.SourceObservedAt != "" {
				return nil, "", ErrInvalid
			}
			in.Data, in.Metadata = json.RawMessage("null"), json.RawMessage("{}")
			continue
		}
		if len(in.Data) == 0 || len(in.Data) > records.MaxRecordBytes || len(in.Metadata) > 16384 {
			return nil, "", ErrInvalid
		}
		var err error
		in.Data, err = records.CanonicalJSON(in.Data)
		if err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		if len(in.Metadata) == 0 {
			in.Metadata = json.RawMessage("{}")
		}
		in.Metadata, err = records.CanonicalJSON(in.Metadata)
		if err != nil || len(in.Metadata) == 0 || in.Metadata[0] != '{' {
			return nil, "", ErrInvalid
		}
		if in.SourceObservedAt != "" {
			t, err := time.Parse(time.RFC3339Nano, in.SourceObservedAt)
			if err != nil {
				return nil, "", ErrInvalid
			}
			in.SourceObservedAt = t.UTC().Format(time.RFC3339Nano)
		}
	}
	body, err := json.Marshal(struct {
		Delete bool
		Inputs []records.Input
	}{deleting, inputs})
	if err != nil || len(body) > 8<<20 {
		return nil, "", ErrInvalid
	}
	return inputs, records.Hash(body), nil
}

func (s *Store) stage(name string) {
	if s.Observe != nil {
		s.Observe(name)
	}
}

func (s *Store) Write(ctx context.Context, tenant string, inputs []records.Input, deleting bool, key string) (Receipt, error) {
	var empty Receipt
	inputs, hash, err := normalize(tenant, inputs, deleting, key)
	if err != nil {
		return empty, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return empty, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".tenants (tenant) VALUES ($1) ON CONFLICT DO NOTHING", tenant); err != nil {
		return empty, err
	}
	var sequence, pendingBytes, pendingBatches int64
	// Short row lock orders commits, retries and capacity for this tenant only.
	if err = tx.QueryRowContext(ctx, "SELECT accepted,pending_bytes,pending_batches FROM "+s.ns+".tenants WHERE tenant=$1 FOR UPDATE", tenant).Scan(&sequence, &pendingBytes, &pendingBatches); err != nil {
		return empty, err
	}
	if key != "" {
		var oldHash string
		var body []byte
		err = tx.QueryRowContext(ctx, "SELECT hash,result FROM "+s.ns+".retries WHERE tenant=$1 AND key=$2", tenant, key).Scan(&oldHash, &body)
		if err == nil {
			if oldHash != hash {
				return empty, ErrRetry
			}
			var out Receipt
			err = json.Unmarshal(body, &out)
			return out, err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return empty, err
		}
	}
	out := Receipt{Tenant: tenant, Results: make([]Item, 0, len(inputs))}
	batch := Batch{Tenant: tenant, Sequence: sequence + 1}
	for _, in := range inputs {
		var revision int64
		var oldHash, meta string
		var deleted bool
		err = tx.QueryRowContext(ctx, "SELECT revision,hash,metadata,deleted FROM "+s.ns+".heads WHERE tenant=$1 AND id=$2", tenant, in.RecordID).Scan(&revision, &oldHash, &meta, &deleted)
		exists := err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return empty, err
		}
		if in.ExpectedRevision != nil && *in.ExpectedRevision != revision {
			return empty, ErrRevision
		}
		payloadHash := records.Hash(in.Data)
		if deleting {
			payloadHash = ""
		}
		unchanged := exists && ((deleting && deleted) || (!deleting && !deleted && oldHash == payloadHash && meta == string(in.Metadata)))
		status := "unchanged"
		if unchanged {
			if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".heads SET source_observed_at=$3 WHERE tenant=$1 AND id=$2", tenant, in.RecordID, in.SourceObservedAt); err != nil {
				return empty, err
			}
		} else {
			revision++
			status = "replaced"
			if !exists || deleted {
				status = "created"
			}
			change := Change{in.RecordID, revision, payloadHash, string(in.Data), string(in.Metadata), deleting, in.SourceObservedAt}
			batch.Changes = append(batch.Changes, change)
			_, err = tx.ExecContext(ctx, `INSERT INTO `+s.ns+`.heads (tenant,id,revision,hash,data,metadata,deleted,source_observed_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
ON CONFLICT(tenant,id) DO UPDATE SET revision=excluded.revision,hash=excluded.hash,data=excluded.data,metadata=excluded.metadata,deleted=excluded.deleted,source_observed_at=excluded.source_observed_at,snapshot=NULL`, tenant, in.RecordID, revision, payloadHash, string(in.Data), string(in.Metadata), deleting, in.SourceObservedAt)
			if err != nil {
				return empty, err
			}
		}
		if deleting {
			status = "deleted"
		}
		out.Results = append(out.Results, Item{in.RecordID, revision, status, payloadHash})
	}
	if len(batch.Changes) > 0 {
		body, err := json.Marshal(batch)
		if err != nil {
			return empty, err
		}
		n := int64(len(body))
		if n > s.limits.PendingBytes-pendingBytes || pendingBatches >= s.limits.PendingBatches {
			return empty, ErrCapacity
		}
		sequence = batch.Sequence
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".outbox VALUES ($1,$2,$3,$4,$5)", tenant, sequence, body, records.Hash(body), n); err != nil {
			return empty, err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".tenants SET accepted=$2,pending_bytes=pending_bytes+$3,pending_batches=pending_batches+1 WHERE tenant=$1", tenant, sequence, n); err != nil {
			return empty, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".publication_queue (tenant) VALUES ($1) ON CONFLICT DO NOTHING", tenant); err != nil {
			return empty, err
		}
	}
	out.Token = sequence
	if key != "" {
		body, _ := json.Marshal(out)
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.ns+".retries VALUES ($1,$2,$3,$4)", tenant, key, hash, body); err != nil {
			return empty, err
		}
	}
	s.stage("before_write_commit")
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	s.stage("after_write_commit")
	return out, nil
}

func (s *Store) Status(ctx context.Context, tenant string) (Status, error) {
	var v Status
	err := s.db.QueryRowContext(ctx, "SELECT accepted,published,snapshot,pending_bytes,pending_batches FROM "+s.ns+".tenants WHERE tenant=$1", tenant).Scan(&v.Accepted, &v.Published, &v.Snapshot, &v.PendingBytes, &v.PendingBatches)
	return v, err
}

func (s *Store) Head(ctx context.Context, tenant, id string) (Head, error) {
	var h Head
	var data sql.NullString
	var snap sql.NullInt64
	err := s.db.QueryRowContext(ctx, "SELECT id,revision,hash,data,metadata,deleted,source_observed_at,snapshot FROM "+s.ns+".heads WHERE tenant=$1 AND id=$2", tenant, id).Scan(&h.ID, &h.Revision, &h.Hash, &data, &h.Metadata, &h.Deleted, &h.SourceObservedAt, &snap)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && h.Deleted) {
		return h, ErrNotFound
	}
	h.Data, h.DataResident, h.Snapshot = data.String, data.Valid, snap.Int64
	if err == nil && !data.Valid && !snap.Valid {
		return h, ErrInvariant
	}
	return h, err
}

// Next reads an entire atomic request from one MVCC statement. No SKIP LOCKED:
// skipping an earlier batch would violate the published prefix.
func (s *Store) Next(ctx context.Context, tenant string) (*Batch, error) {
	var accepted, published int64
	var body []byte
	var hash sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT t.accepted,t.published,o.body,o.hash FROM `+s.ns+`.tenants t LEFT JOIN `+s.ns+`.outbox o ON o.tenant=t.tenant AND o.sequence=t.published+1 WHERE t.tenant=$1`, tenant).Scan(&accepted, &published, &body, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if accepted == published {
		return nil, nil
	}
	if !hash.Valid || records.Hash(body) != hash.String {
		return nil, ErrInvariant
	}
	var b Batch
	if err = json.Unmarshal(body, &b); err != nil {
		return nil, err
	}
	if b.Tenant != tenant || b.Sequence != published+1 || len(b.Changes) == 0 || len(b.Changes) > records.MaxBatch {
		return nil, ErrInvariant
	}
	b.Hash = hash.String
	return &b, nil
}

// Claim mints an epoch, but ownership is NOT active until the lake fence commits.
func (s *Store) Claim(ctx context.Context) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return 0, err
	}
	var epoch int64
	var version int
	var maintenance string
	if err = tx.QueryRowContext(ctx, "SELECT version,maintenance_token FROM "+s.ns+".control WHERE id=1 FOR UPDATE").Scan(&version, &maintenance); err != nil {
		return 0, err
	}
	if version != 3 {
		return 0, ErrInvariant
	}
	if maintenance != "" {
		return 0, ErrMaintenanceBlocked
	}
	if err = tx.QueryRowContext(ctx, "UPDATE "+s.ns+".control SET epoch=epoch+1 WHERE id=1 RETURNING epoch").Scan(&epoch); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return epoch, nil
}

func (s *Store) Acknowledge(ctx context.Context, b Batch, snapshot, epoch int64) error {
	if snapshot <= 0 || epoch <= 0 {
		return ErrInvariant
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	var current int64
	// Prevent an ownership change during the short acknowledgment transaction.
	if err = tx.QueryRowContext(ctx, "SELECT epoch FROM "+s.ns+".control WHERE id=1 FOR SHARE").Scan(&current); err != nil {
		return err
	}
	if current != epoch {
		return ErrFenced
	}
	var published int64
	if err = tx.QueryRowContext(ctx, "SELECT published FROM "+s.ns+".tenants WHERE tenant=$1 FOR UPDATE", b.Tenant).Scan(&published); err != nil {
		return err
	}
	if b.Sequence <= published {
		return nil
	}
	if b.Sequence != published+1 {
		return ErrInvariant
	}
	var hash string
	var n int64
	var body []byte
	if err = tx.QueryRowContext(ctx, "SELECT hash,bytes,body FROM "+s.ns+".outbox WHERE tenant=$1 AND sequence=$2", b.Tenant, b.Sequence).Scan(&hash, &n, &body); err != nil {
		return err
	}
	encoded, err := json.Marshal(b)
	if err != nil || hash != b.Hash || records.Hash(encoded) != hash || records.Hash(body) != hash {
		return ErrInvariant
	}
	for _, c := range b.Changes {
		if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".heads SET data=NULL,snapshot=$4 WHERE tenant=$1 AND id=$2 AND revision=$3", b.Tenant, c.ID, c.Revision, snapshot); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.ns+".outbox WHERE tenant=$1 AND sequence=$2", b.Tenant, b.Sequence); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".tenants SET published=$2,snapshot=$3,pending_bytes=pending_bytes-$4,pending_batches=pending_batches-1 WHERE tenant=$1", b.Tenant, b.Sequence, snapshot, n); err != nil {
		return err
	}
	// Requeue at the tail after ONE batch. This is committed atomically with
	// acknowledgment; a continuously busy tenant cannot keep an old queue age.
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".publication_queue SET due_at=clock_timestamp(),failures=0,last_error='' WHERE tenant=$1", b.Tenant); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.ns+".publication_queue q USING "+s.ns+".tenants t WHERE q.tenant=t.tenant AND t.tenant=$1 AND t.accepted=t.published", b.Tenant); err != nil {
		return err
	}
	s.stage("before_ack_commit")
	if err = tx.Commit(); err != nil {
		return err
	}
	s.stage("after_ack_commit")
	return nil
}

func (s *Store) WaitPublished(ctx context.Context, tenant string, token int64) (Status, error) {
	if !validID(tenant) || token < 0 {
		return Status{}, ErrInvalid
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		v, err := s.Status(ctx, tenant)
		if err != nil {
			return v, err
		}
		if v.Published >= token {
			return v, nil
		}
		select {
		case <-ctx.Done():
			return Status{}, ctx.Err()
		case <-tick.C:
		}
	}
}
