// Package lakerecords implements conditional record mutations on catalog-backed
// Iceberg tables, with a PostgreSQL-backed admission queue and recovery loop.
// It does not implement the public HTTP API or general lake maintenance.
package lakerecords

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

var (
	ErrConflict = errors.New("record revision or operation conflicts")
	ErrNotFound = errors.New("record not found")
	ErrEvidence = errors.New("record evidence inconsistent")
	ErrUnknown  = errors.New("commit outcome unknown; reconcile before retry")
)

// OpenDB returns an independently attached DuckDB instance owned by the caller.
// Its catalog must disable transaction-file removal on unknown commit outcomes.
// Query readers never share a writable local DuckDB file or a writer mutex.
type OpenDB func(context.Context) (*sql.DB, error)

type BulkRegistrationFile struct {
	Source    string `json:"source"`
	Digest    string `json:"digest"`
	Rows      int64  `json:"rows"`
	Bytes     int64  `json:"bytes"`
	Partition *int32 `json:"partition,omitempty"`
	ETag      string `json:"etag,omitempty"`
	VersionID string `json:"version_id,omitempty"`
}

// RegisterBulkFiles is an engine boundary, not an Iceberg implementation.
// The deployment adapter may register immutable, already-conforming Parquet
// directly in one catalog commit. Store independently verifies the published
// snapshot delta before any durable segment checkpoint advances.
type RegisterBulkFiles func(context.Context, string, TableSnapshot, string, []BulkRegistrationFile) error

// RegisterPreparedFiles is the narrower existing-object publication port. Its
// final string is a durable REST-catalog idempotency key for the logical page;
// retries must reuse it even after the native caller loses its response.
type RegisterPreparedFiles func(context.Context, string, TableSnapshot, string, string, []BulkRegistrationFile) error

type Store struct {
	open                  OpenDB
	load                  LoadTableSnapshot // trusted current pointer for immutable publication verification
	prefix                string
	limits                jsonprofile.Limits
	scalarLimit           int
	subtreeEnabled        bool
	sessions              *publicationSessions // private to one automatic publisher, never query readers
	bulkMemoryMiB         int
	bulkTempMiB           int
	bulkRegister          RegisterBulkFiles
	projectionPublisher   *projectionPublisher
	projectionPreparation *projectionPreparation
	externalPayloads      externalPayloadReader
}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

func New(open OpenDB, catalog, namespace string) (*Store, error) {
	if open == nil || !identifier.MatchString(catalog) || !identifier.MatchString(namespace) {
		return nil, errors.New("invalid lake record configuration")
	}
	return &Store{open: open, prefix: catalog + "." + namespace, limits: jsonprofile.DefaultLimits(), bulkMemoryMiB: 512, bulkTempMiB: 2048}, nil
}

// WithBulkResources configures the explicit import worker only. These are fixed
// per-process bounds, not estimates derived from collection size. Normal query
// and live-write engines retain their smaller deployment profile.
func (s *Store) WithBulkResources(memoryMiB, tempMiB int) (*Store, error) {
	if memoryMiB < 256 || memoryMiB > 32768 || tempMiB < 512 || tempMiB > 262144 {
		return nil, errors.New("invalid bulk resource limits")
	}
	next := *s
	next.bulkMemoryMiB, next.bulkTempMiB = memoryMiB, tempMiB
	return &next, nil
}

// WithPublicationSnapshotLoader binds post-commit verification to a catalog
// pointer captured independently from the writer. The verifier scans that exact
// immutable snapshot; it does not depend on a long-lived attached catalog's
// transaction state. Stores without a loader retain the direct adapter behavior
// for isolated callers, which already opens a fresh verifier per operation.
func (s *Store) WithPublicationSnapshotLoader(load LoadTableSnapshot) (*Store, error) {
	if load == nil {
		return nil, ErrQueryCut
	}
	next := *s
	next.load = load
	return &next, nil
}

func (s *Store) WithBulkFileRegistrar(register RegisterBulkFiles) (*Store, error) {
	if register == nil || s.load == nil {
		return nil, ErrQueryCut
	}
	next := *s
	next.bulkRegister = register
	return &next, nil
}

// Mutation is an INTERNAL conditional write contract. An admission layer can
// assign ExpectedRevision; this does not require public API callers to do so.
// Operation IDs are scoped to a record. Current-head retries are recognized;
// superseded retries fail their revision precondition rather than rewriting data.
type Mutation struct {
	Key              jsonprofile.RecordKey
	OperationID      string
	ExpectedRevision int64
	Delete           bool
	Raw              []byte
	external         *preparedExternalPayload
}

type Record struct {
	Key         jsonprofile.RecordKey
	Revision    int64
	OperationID string
	Deleted     bool
	Raw         []byte
	Profile     jsonprofile.Summary
	external    externalPayload
}

type Result struct {
	Revision         int64
	Replayed         bool
	verifiedSnapshot *TableSnapshot // Exact cut independently verified by ApplyBatch.
}

func tableName(c jsonprofile.Collection) (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(encoded)
	// Full identity still appears in every row and predicate; the hash is only
	// a physical alias, not the definition of tenant/collection equality.
	return "c_" + hex.EncodeToString(digest[:28]), nil
}

func (s *Store) table(c jsonprofile.Collection) (string, error) {
	name, err := tableName(c)
	if err != nil {
		return "", err
	}
	return s.prefix + "." + name, nil
}

// EnsureCollection is provisioning, not the hot mutation path. Provisioning must
// complete before concurrent callers start writing to the collection.
func (s *Store) EnsureCollection(ctx context.Context, c jsonprofile.Collection) error {
	table, err := s.table(c)
	if err != nil {
		return err
	}
	db, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+s.prefix); err != nil {
		return err
	}
	var payloadColumn string
	if s.externalPayloads != nil {
		payloadColumn = ", external_payload_bytes_v1 BIGINT"
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+table+` (
		tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR, revision BIGINT,
		operation_id VARCHAR, deleted BOOLEAN, raw_bytes BLOB, content_hash VARCHAR,
		profile_json BLOB, projection_complete BOOLEAN`+payloadColumn+`
	) WITH ('format-version'='2', 'write.parquet.compression-codec'='zstd',
		'write.metadata.delete-after-commit.enabled'='false')`)
	return err
}

func (s *Store) validate(m Mutation) error {
	return s.validateMutation(m, false)
}

func validateMutationIdentity(m Mutation) error {
	if _, err := m.Key.Encoding(); err != nil {
		return err
	}
	if m.OperationID == "" || len(m.OperationID) > 4096 || !utf8.ValidString(m.OperationID) || bytes.IndexByte([]byte(m.OperationID), 0) >= 0 {
		return errors.New("invalid operation ID")
	}
	if m.ExpectedRevision < 0 || m.ExpectedRevision == math.MaxInt64 {
		return errors.New("invalid expected revision")
	}
	return nil
}

// validateMutation permits trusted internal adapters to avoid reparsing raw JSON
// they already validated while decoding the source object. Public admission never
// sets rawValidated and retains the full independent validation boundary.
func (s *Store) validateMutation(m Mutation, rawValidated bool) error {
	if err := validateMutationIdentity(m); err != nil {
		return err
	}
	if m.external != nil {
		if s.externalPayloads == nil || s.load == nil || m.Delete || m.Raw != nil || !m.external.payload.valid() ||
			m.external.profile.Source != recordProfileSource(m) ||
			m.external.objectKey != externalPayloadKey(m.external.tableUUID, m.Key, m.ExpectedRevision+1, m.OperationID) {
			return ErrEvidence
		}
	} else if m.Delete {
		if len(m.Raw) != 0 {
			return errors.New("delete must not contain raw data")
		}
	} else if len(m.Raw) > s.limits.RecordBytes || (!rawValidated && (!utf8.Valid(m.Raw) || !json.Valid(m.Raw))) {
		return errors.New("raw record must be valid UTF-8 JSON within the record byte limit")
	}
	return nil
}

func replay(head Record, m Mutation) bool {
	return head.OperationID == m.OperationID && head.Revision == m.ExpectedRevision+1 && head.Deleted == m.Delete &&
		head.external == m.payload() && bytes.Equal(head.Raw, m.Raw)
}

func recordProfileSource(m Mutation) jsonprofile.Source {
	return jsonprofile.Source{Collection: m.Key.Collection, Slice: m.Key.RecordID, Snapshot: fmt.Sprint(m.ExpectedRevision + 1)}
}

// Apply acknowledges only a committed row verified through an independent reader.
// Any commit error is conservatively unknown. A matching durable operation can
// resolve response loss; no failed commit is blindly rebased or automatically
// retried. Historical operation receipts/admission ordering belong above this API.
func (s *Store) Apply(ctx context.Context, m Mutation) (Result, error) {
	results, err := s.ApplyBatch(ctx, []Mutation{m})
	if err != nil {
		return Result{}, err
	}
	return results[0], nil
}

type querier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func read(ctx context.Context, q querier, table string, key jsonprofile.RecordKey) (Record, bool, error) {
	records, err := readMany(ctx, q, table, key.Collection, []string{key.RecordID})
	r, found := records[key.RecordID]
	return r, found, err
}

// One statement binds every requested head to the same Iceberg snapshot. The
// bounded key list avoids a per-record query/attach/verification loop.
func readMany(ctx context.Context, q querier, table string, c jsonprofile.Collection, ids []string) (map[string]Record, error) {
	return readManyFrom(ctx, q, table, nil, c, ids)
}

func readManyFrom(ctx context.Context, q querier, source string, sourceArgs []any, c jsonprofile.Collection, ids []string) (map[string]Record, error) {
	return readHeadsFrom(ctx, q, source, sourceArgs, c, ids, nil, false)
}

// Mutations only compare old raw bytes to the proposed bytes. Preserve the
// full integrity checks, but retain old payloads only when the lengths match,
// bounding retained data by the input even for a batch of small deletes.
func readMutationHeads(ctx context.Context, q querier, source string, sourceArgs []any, c jsonprofile.Collection, mutations []Mutation) (map[string]Record, error) {
	return readMutationHeadsWithPayloads(ctx, q, source, sourceArgs, c, mutations, false)
}

func readMutationHeadsWithPayloads(ctx context.Context, q querier, source string, sourceArgs []any, c jsonprofile.Collection, mutations []Mutation, external bool) (map[string]Record, error) {
	ids := make([]string, len(mutations))
	sizes := make(map[string]int, len(mutations))
	for i, m := range mutations {
		ids[i] = m.Key.RecordID
		sizes[ids[i]] = len(m.Raw)
	}
	return readHeadsFrom(ctx, q, source, sourceArgs, c, ids, sizes, external)
}

func readHeadsFrom(ctx context.Context, q querier, source string, sourceArgs []any, c jsonprofile.Collection, ids []string, comparableSizes map[string]int, external bool) (map[string]Record, error) {
	if len(ids) == 0 || len(ids) > MaxBatchRecords {
		return nil, ErrBatchLimit
	}
	args := append([]any(nil), sourceArgs...)
	args = append(args, c.TenantID, c.CollectionID)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := q.QueryContext(ctx, `SELECT record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete,`+externalPayloadLengthColumn(external)+` FROM `+source+` WHERE tenant_id=? AND collection_id=? AND record_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	// Retain a bounded amount of unequal pre-image data for signed field
	// totals. Larger batches can always use normal publication and exact scans.
	remaining := MaxBatchInputBytes
	records := make(map[string]Record, len(ids))
	for rows.Next() {
		var r Record
		r.Key.Collection = c
		var digest string
		var profile []byte
		var projected bool
		var payloadBytes sql.NullInt64
		if err = rows.Scan(&r.Key.RecordID, &r.Revision, &r.OperationID, &r.Deleted, &r.Raw, &digest, &profile, &projected, &payloadBytes); err != nil {
			return nil, err
		}
		if _, duplicate := records[r.Key.RecordID]; duplicate {
			return nil, fmt.Errorf("%w: duplicate current record", ErrEvidence)
		}
		if r.Revision < 1 || r.OperationID == "" || projected {
			return nil, ErrEvidence
		}
		if payloadBytes.Valid {
			r.external, err = externalPayloadReference(payloadBytes.Int64, digest)
			if err != nil || r.Deleted || r.Raw != nil {
				return nil, ErrEvidence
			}
		} else if hash := sha256.Sum256(r.Raw); hex.EncodeToString(hash[:]) != digest {
			return nil, ErrEvidence
		}
		if r.Deleted {
			if len(r.Raw) != 0 || len(profile) != 0 {
				return nil, ErrEvidence
			}
		} else {
			if (!payloadBytes.Valid && (!utf8.Valid(r.Raw) || !json.Valid(r.Raw))) || json.Unmarshal(profile, &r.Profile) != nil || r.Profile.Source.Collection != c || r.Profile.Source.Slice != r.Key.RecordID || r.Profile.Source.Snapshot != fmt.Sprint(r.Revision) {
				return nil, ErrEvidence
			}
		}
		if expected, compare := comparableSizes[r.Key.RecordID]; compare && expected != len(r.Raw) {
			if len(r.Raw) > remaining {
				r.Raw = nil
			} else {
				remaining -= len(r.Raw)
			}
		}
		records[r.Key.RecordID] = r
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

// Head returns deletion evidence too; Get hides tombstones from record consumers.
func (s *Store) Head(ctx context.Context, key jsonprofile.RecordKey) (Record, error) {
	if _, err := key.Encoding(); err != nil {
		return Record{}, err
	}
	table, err := s.table(key.Collection)
	if err != nil {
		return Record{}, err
	}
	db, err := s.open(ctx)
	if err != nil {
		return Record{}, err
	}
	defer db.Close()
	r, found, err := read(ctx, db, table, key)
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	return r, nil
}

func (s *Store) Get(ctx context.Context, key jsonprofile.RecordKey) (Record, error) {
	r, err := s.Head(ctx, key)
	if err == nil && r.Deleted {
		return Record{}, ErrNotFound
	}
	return r, err
}
