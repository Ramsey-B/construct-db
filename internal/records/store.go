package records

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

const MaxRecordBytes = 1024 * 1024
const MaxBatch = 1000

type Error struct {
	Code    string
	Message string
	Index   *int `json:"index,omitempty"`
}

func (e *Error) Error() string       { return e.Message }
func problem(code, msg string) error { return &Error{Code: code, Message: msg} }

type Input struct {
	RecordID         string          `json:"record_id"`
	Data             json.RawMessage `json:"data,omitempty"`
	Metadata         json.RawMessage `json:"metadata,omitempty"`
	SourceObservedAt string          `json:"source_observed_at,omitempty"`
	ExpectedRevision *int64          `json:"expected_revision,omitempty"`
}
type Result struct {
	TenantID    string `json:"tenant_id"`
	RecordID    string `json:"record_id"`
	Status      string `json:"status"`
	Revision    int64  `json:"revision"`
	PayloadHash string `json:"payload_hash,omitempty"`
	SnapshotID  string `json:"snapshot_id"`
}
type BatchResult struct {
	Results    []Result `json:"results"`
	SnapshotID string   `json:"snapshot_id"`
}
type Record struct {
	TenantID         string          `json:"tenant_id"`
	RecordID         string          `json:"record_id"`
	Revision         int64           `json:"revision"`
	PayloadHash      string          `json:"payload_hash,omitempty"`
	Data             json.RawMessage `json:"data"`
	Metadata         json.RawMessage `json:"metadata"`
	Deleted          bool            `json:"deleted"`
	SnapshotID       string          `json:"snapshot_id"`
	FirstSeenAt      string          `json:"first_seen_at"`
	LastSeenAt       string          `json:"last_seen_at"`
	UpdatedAt        string          `json:"updated_at"`
	SourceObservedAt string          `json:"source_observed_at,omitempty"`
}

type Store struct {
	db                      *sql.DB
	mu                      storeGate
	objectClient            *objectClient
	queryReadMode           string
	optimizer               OptimizerConfig
	optimizerError          string
	evictionError           string
	evictionCursor          string
	maxResidentPayloadBytes int64
	catalogPath             string
	diskMinFreeBytes        int64
	diskProbe               func(string) (diskSample, error) // Internal deterministic fault injection; not caller-controlled.
}

func Open(path string) (*Store, error) {
	return OpenWithOptions(context.Background(), path, OpenOptions{})
}

// Configure read routing and object access before any derived-data rebuild.
// The compatibility Open wrapper retains the embedded heads reference mode.
type OpenOptions struct {
	QueryReadMode           string
	S3                      *S3Config
	MaxResidentPayloadBytes int64 // Zero disables admission limits, not accounting.
	DiskMinFreeBytes        int64 // Zero disables the catalog-filesystem mutation watermark.
}

type S3Config struct {
	Endpoint, AccessKey, SecretKey, Region string
}

func OpenWithOptions(ctx context.Context, path string, opts OpenOptions) (*Store, error) {
	if opts.MaxResidentPayloadBytes < 0 {
		return nil, fmt.Errorf("MaxResidentPayloadBytes must be nonnegative")
	}
	if opts.DiskMinFreeBytes < 0 || opts.DiskMinFreeBytes > 0 && (path == "" || path == ":memory:") {
		return nil, fmt.Errorf("DiskMinFreeBytes must be nonnegative and requires a file-backed catalog when enabled")
	}
	if opts.QueryReadMode == "" {
		opts.QueryReadMode = "heads"
	}
	if opts.QueryReadMode != "heads" && opts.QueryReadMode != "parquet" {
		return nil, fmt.Errorf("QUERY_READ_MODE must be heads or parquet")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
	}
	s := &Store{queryReadMode: opts.QueryReadMode, maxResidentPayloadBytes: opts.MaxResidentPayloadBytes, catalogPath: path, diskMinFreeBytes: opts.DiskMinFreeBytes}
	// Check before opening/replaying the database or running write migrations.
	if err := s.checkDiskSpace(ctx); err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s.db = db
	if cfg := opts.S3; cfg != nil {
		if err = s.ConfigureS3(ctx, cfg.Endpoint, cfg.AccessKey, cfg.SecretKey, cfg.Region); err != nil {
			db.Close()
			return nil, err
		}
	}
	_, err = db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS tenants (tenant_id VARCHAR PRIMARY KEY, snapshot BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS heads (
 tenant_id VARCHAR, record_id VARCHAR, revision BIGINT NOT NULL, payload_hash VARCHAR NOT NULL,
 data VARCHAR NOT NULL, metadata VARCHAR NOT NULL, deleted BOOLEAN NOT NULL,
 snapshot BIGINT NOT NULL, first_seen VARCHAR NOT NULL, last_seen VARCHAR NOT NULL,
 updated_at VARCHAR NOT NULL, source_observed_at VARCHAR NOT NULL,
 PRIMARY KEY (tenant_id, record_id));
CREATE TABLE IF NOT EXISTS revisions (
 tenant_id VARCHAR, record_id VARCHAR, revision BIGINT, snapshot BIGINT,
 payload_hash VARCHAR, data VARCHAR, metadata VARCHAR, deleted BOOLEAN,
 ingested_at VARCHAR, source_observed_at VARCHAR, flush_batch VARCHAR,
 PRIMARY KEY (tenant_id, record_id, revision));
CREATE TABLE IF NOT EXISTS requests (
 tenant_id VARCHAR, key VARCHAR, request_hash VARCHAR, result VARCHAR,
 PRIMARY KEY (tenant_id, key));
CREATE TABLE IF NOT EXISTS flush_batches (
 batch_id VARCHAR PRIMARY KEY, tenant_id VARCHAR, row_count BIGINT,
 destination VARCHAR, state VARCHAR, created_at VARCHAR, published_at VARCHAR);
CREATE TABLE IF NOT EXISTS catalog_reclamation (id INTEGER PRIMARY KEY,last_attempt BIGINT);
INSERT INTO catalog_reclamation VALUES(1,0) ON CONFLICT DO NOTHING;
`)
	if err != nil {
		db.Close()
		return nil, err
	}
	if err = s.initArchiveSizes(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = s.initPayloadResidency(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = s.initPayloadBudget(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = initCatalog(db); err != nil {
		db.Close()
		return nil, err
	}
	if err = initCatalogTotals(db); err == nil {
		err = s.backfillCatalogTotals(ctx)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	if err = initDescriptions(db); err != nil {
		db.Close()
		return nil, err
	}
	if err = initMaintenance(db); err != nil {
		db.Close()
		return nil, err
	}
	if err = initOptimizer(db); err != nil {
		db.Close()
		return nil, err
	}
	if err = initDescriptionSummaries(db); err != nil {
		db.Close()
		return nil, err
	}
	// Invalidate derived summaries before any legacy profile reconstruction.
	// This ordering also covers a crash halfway through that older migration.
	var rebuildingProfiles bool
	err = db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM heads h LEFT JOIN record_profiles p ON h.tenant_id=p.tenant_id AND h.record_id=p.record_id WHERE NOT h.deleted AND (p.record_id IS NULL OR p.numbers IS NULL OR p.query_costs IS NULL))`).Scan(&rebuildingProfiles)
	if err == nil && rebuildingProfiles {
		err = resetDescriptionSummaries(db)
	}
	if err == nil {
		err = s.backfillCatalog(ctx)
	}
	if err == nil {
		err = s.backfillDescriptionSummaries(ctx)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }
func (s *Store) Ping(ctx context.Context) error {
	if err := s.mu.Foreground(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()
	return s.db.PingContext(ctx)
}
func Hash(b []byte) string { h := sha256.Sum256(b); return "sha256:" + hex.EncodeToString(h[:]) }
func validID(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 2048 && !strings.ContainsRune(s, 0)
}

func (s *Store) Write(ctx context.Context, tenant string, inputs []Input, deleting bool, key string) (BatchResult, error) {
	var empty BatchResult
	if !validID(tenant) {
		return empty, problem("invalid_request", "tenant_id must be a nonempty string of at most 2048 bytes")
	}
	if len(key) > 2048 {
		return empty, problem("invalid_request", "idempotency_key exceeds 2048 bytes")
	}
	if len(inputs) == 0 || len(inputs) > MaxBatch {
		return empty, problem("invalid_request", "batch requires 1 to 1000 records")
	}
	inputs = append([]Input(nil), inputs...)
	seen := map[string]bool{}
	for i := range inputs {
		in := &inputs[i]
		if !validID(in.RecordID) || seen[in.RecordID] {
			return empty, &Error{Code: "invalid_request", Message: "record_id must be nonempty, bounded, and unique within the batch", Index: &i}
		}
		seen[in.RecordID] = true
		if in.ExpectedRevision != nil && *in.ExpectedRevision < 0 {
			return empty, problem("invalid_request", "expected_revision cannot be negative")
		}
		if deleting {
			if len(in.Data) > 0 || len(in.Metadata) > 0 || in.SourceObservedAt != "" {
				return empty, problem("invalid_request", "delete accepts identity and expected_revision only")
			}
			in.Data, in.Metadata = json.RawMessage("null"), json.RawMessage("{}")
		} else {
			if len(in.Data) == 0 {
				return empty, problem("invalid_request", "data is required (JSON null is allowed)")
			}
			if len(in.Data) > MaxRecordBytes || len(in.Metadata) > 16384 {
				return empty, problem("too_large", "record exceeds 1 MiB or metadata exceeds 16 KiB")
			}
			var err error
			in.Data, err = CanonicalJSON(in.Data)
			if err != nil {
				return empty, &Error{Code: "invalid_json", Message: err.Error(), Index: &i}
			}
			if len(in.Metadata) == 0 {
				in.Metadata = json.RawMessage("{}")
			}
			in.Metadata, err = CanonicalJSON(in.Metadata)
			if err != nil || len(in.Metadata) == 0 || in.Metadata[0] != '{' {
				return empty, problem("invalid_request", "metadata must be a JSON object without duplicate keys")
			}
			if in.SourceObservedAt != "" {
				t, err := time.Parse(time.RFC3339Nano, in.SourceObservedAt)
				if err != nil {
					return empty, problem("invalid_request", "source_observed_at must be RFC3339")
				}
				in.SourceObservedAt = t.UTC().Format(time.RFC3339Nano)
			}
		}
	}
	b, _ := json.Marshal(struct {
		Delete bool
		Inputs []Input
	}{deleting, inputs})
	requestHash := Hash(b)
	if err := s.mu.Foreground(ctx); err != nil {
		return empty, err
	}
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if key != "" {
		var hash, body string
		err := tx.QueryRowContext(ctx, "SELECT request_hash, result FROM requests WHERE tenant_id=? AND key=?", tenant, key).Scan(&hash, &body)
		if err == nil {
			if hash != requestHash {
				return empty, problem("idempotency_conflict", "idempotency key was already used for a different request")
			}
			var out BatchResult
			err = json.Unmarshal([]byte(body), &out)
			return out, err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return empty, err
		}
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return empty, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO tenants VALUES (?,0) ON CONFLICT DO NOTHING", tenant); err != nil {
		return empty, err
	}
	var snapshot int64
	if err = tx.QueryRowContext(ctx, "SELECT snapshot FROM tenants WHERE tenant_id=?", tenant).Scan(&snapshot); err != nil {
		return empty, err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	out := BatchResult{Results: make([]Result, 0, len(inputs))}
	changed := false
	for i, in := range inputs {
		var rev int64
		var oldHash, oldMetadata string
		var deleted bool
		err = tx.QueryRowContext(ctx, "SELECT revision,payload_hash,metadata,deleted FROM heads WHERE tenant_id=? AND record_id=?", tenant, in.RecordID).Scan(&rev, &oldHash, &oldMetadata, &deleted)
		exists := err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return empty, err
		}
		if in.ExpectedRevision != nil && *in.ExpectedRevision != rev {
			return empty, &Error{Code: "revision_conflict", Message: fmt.Sprintf("expected revision %d but current revision is %d", *in.ExpectedRevision, rev), Index: &i}
		}
		hash := Hash(in.Data)
		if deleting {
			hash = ""
		}
		status := "replaced"
		unchanged := exists && ((deleting && deleted) || (!deleting && !deleted && hash == oldHash && string(in.Metadata) == oldMetadata))
		if unchanged {
			status = "unchanged"
			if deleting {
				status = "deleted"
			}
			if _, err = tx.ExecContext(ctx, "UPDATE heads SET last_seen=?,source_observed_at=? WHERE tenant_id=? AND record_id=?", now, in.SourceObservedAt, tenant, in.RecordID); err != nil {
				return empty, err
			}
		} else {
			residentBytes := int64(0)
			if !deleting {
				residentBytes = int64(len(in.Data))
				if err = changePayloadBudget(ctx, tx, residentBytes, s.maxResidentPayloadBytes); err != nil {
					var e *Error
					if errors.As(err, &e) {
						e.Index = &i
					}
					return empty, err
				}
			}
			if err = changeDescriptionSummary(ctx, tx, tenant, in.RecordID, oldMetadata, -1); err != nil {
				return empty, err
			}
			if !changed {
				snapshot++
				changed = true
			}
			rev++
			if !exists || deleted {
				status = "created"
			}
			if deleting {
				status = "deleted"
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO heads VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,record_id) DO UPDATE SET
revision=excluded.revision,payload_hash=excluded.payload_hash,data=excluded.data,metadata=excluded.metadata,deleted=excluded.deleted,
snapshot=excluded.snapshot,last_seen=excluded.last_seen,updated_at=excluded.updated_at,source_observed_at=excluded.source_observed_at`, tenant, in.RecordID, rev, hash, string(in.Data), string(in.Metadata), deleting, snapshot, now, now, now, in.SourceObservedAt)
			if err != nil {
				return empty, err
			}
			_, err = tx.ExecContext(ctx, "UPDATE revisions SET superseded_at=? WHERE tenant_id=? AND record_id=? AND revision=?", now, tenant, in.RecordID, rev-1)
			if err != nil {
				return empty, err
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO revisions (tenant_id,record_id,revision,snapshot,payload_hash,data,metadata,deleted,ingested_at,source_observed_at,flush_batch,payload_bytes,metadata_bytes,resident_payload_bytes) VALUES (?,?,?,?,?,?,?,?,?,?,NULL,?,?,?)", tenant, in.RecordID, rev, snapshot, hash, string(in.Data), string(in.Metadata), deleting, now, in.SourceObservedAt, len(in.Data), len(in.Metadata), residentBytes)
			if err != nil {
				return empty, err
			}
			if err = updateProfile(ctx, tx, tenant, in.RecordID, string(in.Data), deleting); err != nil {
				return empty, err
			}
			if !deleting {
				if err = changeDescriptionSummary(ctx, tx, tenant, in.RecordID, string(in.Metadata), 1); err != nil {
					return empty, err
				}
			}
		}
		out.Results = append(out.Results, Result{TenantID: tenant, RecordID: in.RecordID, Status: status, Revision: rev, PayloadHash: hash})
	}
	out.SnapshotID = strconv.FormatInt(snapshot, 10)
	for i := range out.Results {
		out.Results[i].SnapshotID = out.SnapshotID
	}
	if changed {
		if _, err = tx.ExecContext(ctx, "UPDATE tenants SET snapshot=? WHERE tenant_id=?", snapshot, tenant); err != nil {
			return empty, err
		}
	}
	if key != "" {
		body, _ := json.Marshal(out)
		if _, err = tx.ExecContext(ctx, "INSERT INTO requests VALUES (?,?,?,?)", tenant, key, requestHash, string(body)); err != nil {
			return empty, err
		}
	}
	if err = s.checkDiskSpace(ctx); err != nil {
		return empty, err
	}
	if err = tx.Commit(); err != nil {
		return empty, err
	}
	return out, nil
}

func (s *Store) Get(ctx context.Context, tenant, id string) (Record, error) {
	var r Record
	if !validID(tenant) || !validID(id) {
		return r, problem("invalid_request", "tenant_id and record_id are required")
	}
	if err := s.mu.Foreground(ctx); err != nil {
		return Record{}, err
	}
	defer s.mu.Unlock()
	var data, meta string
	var snapshot int64
	err := s.db.QueryRowContext(ctx, `SELECT h.tenant_id,h.record_id,h.revision,h.payload_hash,CASE WHEN ? THEN '' ELSE h.data END,h.metadata,h.deleted,t.snapshot,h.first_seen,h.last_seen,h.updated_at,h.source_observed_at
FROM heads h JOIN tenants t ON t.tenant_id=h.tenant_id WHERE h.tenant_id=? AND h.record_id=?`, s.queryReadMode == "parquet", tenant, id).Scan(&r.TenantID, &r.RecordID, &r.Revision, &r.PayloadHash, &data, &meta, &r.Deleted, &snapshot, &r.FirstSeenAt, &r.LastSeenAt, &r.UpdatedAt, &r.SourceObservedAt)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && r.Deleted) {
		return Record{}, problem("not_found", "record does not exist in current state")
	}
	if err != nil {
		return r, err
	}
	if s.queryReadMode == "parquet" {
		data, err = s.readPointPayloadLocked(ctx, r, meta)
		if err != nil {
			return Record{}, err
		}
	}
	r.Data = json.RawMessage(data)
	r.Metadata = json.RawMessage(meta)
	r.SnapshotID = strconv.FormatInt(snapshot, 10)
	return r, nil
}
