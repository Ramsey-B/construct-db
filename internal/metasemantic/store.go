package metasemantic

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/metanav"
)

type Store struct {
	db        *sql.DB
	namespace string
}

func NewStore(db *sql.DB, namespace string) (*Store, error) {
	if db == nil || namespace == "" || len(namespace) > 4096 {
		return nil, errors.New("semantic store configuration")
	}
	return &Store{db: db, namespace: namespace}, nil
}

func (s *Store) Init(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS json_schema;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE IF NOT EXISTS json_schema.semantic_documents (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, document_id TEXT NOT NULL,
 digest TEXT NOT NULL, collection TEXT NOT NULL, text TEXT NOT NULL,
 priority INTEGER NOT NULL, document JSONB NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(namespace,tenant,document_id),
 CHECK(octet_length(digest)=64), CHECK(octet_length(text)<=65536)
);
CREATE INDEX IF NOT EXISTS semantic_documents_digest
 ON json_schema.semantic_documents(namespace,tenant,digest);
CREATE TABLE IF NOT EXISTS json_schema.semantic_refresh_runs (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 refresh_id TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(namespace,tenant,model),
 UNIQUE(namespace,tenant,model,refresh_id)
);
CREATE TABLE IF NOT EXISTS json_schema.semantic_refresh_documents (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 refresh_id TEXT NOT NULL, document_id TEXT NOT NULL,
 digest TEXT NOT NULL, collection TEXT NOT NULL, text TEXT NOT NULL,
 priority INTEGER NOT NULL, document JSONB NOT NULL,
 PRIMARY KEY(namespace,tenant,model,refresh_id,document_id),
 FOREIGN KEY(namespace,tenant,model,refresh_id)
  REFERENCES json_schema.semantic_refresh_runs(namespace,tenant,model,refresh_id)
  ON DELETE CASCADE,
 CHECK(octet_length(digest)=64), CHECK(octet_length(text)<=65536)
);
CREATE TABLE IF NOT EXISTS json_schema.embedding_jobs (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 digest TEXT NOT NULL, text TEXT NOT NULL, priority INTEGER NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0, not_before TIMESTAMPTZ NOT NULL DEFAULT now(),
 lease TEXT NOT NULL DEFAULT '', lease_until TIMESTAMPTZ,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(namespace,tenant,model,digest),
 CHECK(octet_length(digest)=64), CHECK(octet_length(text)<=65536)
);
CREATE INDEX IF NOT EXISTS embedding_jobs_claim
 ON json_schema.embedding_jobs(namespace,tenant,model,not_before,priority,digest);
CREATE TABLE IF NOT EXISTS json_schema.embedding_vectors (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 digest TEXT NOT NULL, dimensions INTEGER NOT NULL,
 embedding vector NOT NULL, prompt_tokens BIGINT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(namespace,tenant,model,digest),
 CHECK(dimensions>0 AND dimensions<=4096),
 CHECK(vector_dims(embedding)=dimensions), CHECK(prompt_tokens>=0)
);
CREATE TABLE IF NOT EXISTS json_schema.embedding_usage (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 day DATE NOT NULL, requests BIGINT NOT NULL, prompt_tokens BIGINT NOT NULL,
 PRIMARY KEY(namespace,tenant,model,day),
 CHECK(requests>=0 AND prompt_tokens>=0)
);
CREATE TABLE IF NOT EXISTS json_schema.embedding_reservations (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 reservation TEXT NOT NULL, day DATE NOT NULL DEFAULT current_date,
 reserved_tokens BIGINT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
 PRIMARY KEY(namespace,tenant,model,reservation),
 CHECK(reserved_tokens>=0)
);
CREATE INDEX IF NOT EXISTS embedding_reservations_active
 ON json_schema.embedding_reservations(namespace,tenant,model,day,expires_at);
CREATE TABLE IF NOT EXISTS json_schema.embedding_budget_state (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, model TEXT NOT NULL,
 day DATE NOT NULL, exhausted BOOLEAN NOT NULL,
 PRIMARY KEY(namespace,tenant,model)
);`)
	return err
}

func (s *Store) Refresh(ctx context.Context, tenant, model string, documents []metanav.Document) error {
	refresh, err := s.BeginRefresh(ctx, tenant, model)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = s.AbortRefresh(context.WithoutCancel(ctx), tenant, model, refresh)
		}
	}()
	for start := 0; start < len(documents); start += 100 {
		end := min(start+100, len(documents))
		if err = s.RefreshPage(ctx, tenant, model, refresh, documents[start:end]); err != nil {
			return err
		}
	}
	if err = s.CommitRefresh(ctx, tenant, model, refresh); err != nil {
		return err
	}
	committed = true
	return nil
}

func validRefreshIdentity(tenant, model, refresh string) bool {
	return tenant != "" && len(tenant) <= 4096 && model != "" && len(model) <= 4096 &&
		(refresh == "" || len(refresh) == 32)
}

func (s *Store) BeginRefresh(ctx context.Context, tenant, model string) (string, error) {
	if !validRefreshIdentity(tenant, model, "") {
		return "", errors.New("invalid semantic refresh")
	}
	refresh, err := leaseID()
	if err != nil {
		return "", err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`,
		s.namespace+"\n"+tenant+"\n"+model+"\nsemantic-refresh"); err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.semantic_refresh_runs
WHERE namespace=$1 AND tenant=$2 AND model=$3`, s.namespace, tenant, model); err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.semantic_refresh_runs
(namespace,tenant,model,refresh_id) VALUES($1,$2,$3,$4)`,
		s.namespace, tenant, model, refresh); err != nil {
		return "", err
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	return refresh, nil
}

func validateRefreshPage(tenant string, documents []metanav.Document) ([]byte, error) {
	if len(documents) < 1 || len(documents) > 100 {
		return nil, errors.New("invalid semantic refresh page")
	}
	seen := make(map[string]bool, len(documents))
	for _, document := range documents {
		if !document.Semantic || document.Tenant != tenant || document.ID == "" || len(document.ID) > 4096 ||
			len(document.Digest) != 64 || document.Text == "" || len(document.Text) > 65536 ||
			document.Collection == "" || seen[document.ID] {
			return nil, errors.New("invalid semantic document")
		}
		seen[document.ID] = true
	}
	raw, err := json.Marshal(documents)
	if err != nil || len(raw) > 8<<20 {
		return nil, errors.New("semantic refresh page exceeds metadata budget")
	}
	return raw, nil
}

func (s *Store) RefreshPage(ctx context.Context, tenant, model, refresh string, documents []metanav.Document) error {
	if !validRefreshIdentity(tenant, model, refresh) {
		return errors.New("invalid semantic refresh")
	}
	raw, err := validateRefreshPage(tenant, documents)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.semantic_refresh_runs SET updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND refresh_id=$4`, s.namespace, tenant, model, refresh)
	if err != nil {
		return err
	}
	if n, rowErr := res.RowsAffected(); rowErr != nil || n != 1 {
		return errors.New("semantic refresh superseded")
	}
	res, err = tx.ExecContext(ctx, `INSERT INTO json_schema.semantic_refresh_documents
(namespace,tenant,model,refresh_id,document_id,digest,collection,text,priority,document)
SELECT $1,$2,$3,$4,d->>'id',d->>'digest',d->>'collection',d->>'text',
 CASE d->>'kind' WHEN 'collection' THEN 0 WHEN 'description' THEN 1 WHEN 'structural' THEN 2 ELSE 3 END,d
FROM jsonb_array_elements($5::jsonb) d
ON CONFLICT DO NOTHING`, s.namespace, tenant, model, refresh, raw)
	if err != nil {
		return err
	}
	if n, rowErr := res.RowsAffected(); rowErr != nil || n != int64(len(documents)) {
		return errors.New("duplicate semantic refresh document")
	}
	return tx.Commit()
}

func (s *Store) CommitRefresh(ctx context.Context, tenant, model, refresh string) error {
	if !validRefreshIdentity(tenant, model, refresh) {
		return errors.New("invalid semantic refresh")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE json_schema.semantic_refresh_runs SET updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND refresh_id=$4`, s.namespace, tenant, model, refresh)
	if err != nil {
		return err
	}
	if n, rowErr := res.RowsAffected(); rowErr != nil || n != 1 {
		return errors.New("semantic refresh superseded")
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.semantic_documents d
WHERE d.namespace=$1 AND d.tenant=$2 AND NOT EXISTS (
 SELECT 1 FROM json_schema.semantic_refresh_documents r
 WHERE r.namespace=$1 AND r.tenant=$2 AND r.model=$3 AND r.refresh_id=$4
  AND r.document_id=d.document_id)`, s.namespace, tenant, model, refresh); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.semantic_documents
(namespace,tenant,document_id,digest,collection,text,priority,document)
SELECT namespace,tenant,document_id,digest,collection,text,priority,document
FROM json_schema.semantic_refresh_documents
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND refresh_id=$4
ON CONFLICT(namespace,tenant,document_id) DO UPDATE SET
 digest=excluded.digest,collection=excluded.collection,text=excluded.text,
 priority=excluded.priority,document=excluded.document,updated_at=now()`,
		s.namespace, tenant, model, refresh); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO json_schema.embedding_jobs
(namespace,tenant,model,digest,text,priority)
SELECT $1,$2,$3,d.digest,min(d.text),min(d.priority)
FROM json_schema.semantic_documents d
LEFT JOIN json_schema.embedding_vectors v ON v.namespace=d.namespace AND v.tenant=d.tenant
 AND v.model=$3 AND v.digest=d.digest
WHERE d.namespace=$1 AND d.tenant=$2 AND v.digest IS NULL
GROUP BY d.digest
ON CONFLICT(namespace,tenant,model,digest) DO UPDATE SET
 text=excluded.text,priority=excluded.priority,updated_at=now()`,
		s.namespace, tenant, model); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.embedding_jobs j
WHERE j.namespace=$1 AND j.tenant=$2 AND j.model=$3
 AND NOT EXISTS (SELECT 1 FROM json_schema.semantic_documents d
  WHERE d.namespace=j.namespace AND d.tenant=j.tenant AND d.digest=j.digest)`,
		s.namespace, tenant, model); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.semantic_refresh_runs
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND refresh_id=$4`,
		s.namespace, tenant, model, refresh); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) AbortRefresh(ctx context.Context, tenant, model, refresh string) error {
	if !validRefreshIdentity(tenant, model, refresh) {
		return errors.New("invalid semantic refresh")
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM json_schema.semantic_refresh_runs
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND refresh_id=$4`,
		s.namespace, tenant, model, refresh)
	return err
}

func leaseID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func (s *Store) Reserve(ctx context.Context, tenant, model string, budget metanav.WorkBudget, tokens int64, ttl time.Duration) (string, bool, error) {
	if tenant == "" || model == "" || budget.DailyRequests < 1 || budget.DailyPromptTokens < 1 ||
		tokens < 1 || tokens > 256<<10 || ttl < time.Second || ttl > 10*time.Minute {
		return "", false, errors.New("invalid embedding budget reservation")
	}
	if budget.GlobalDailyRequests == 0 {
		budget.GlobalDailyRequests = budget.DailyRequests
		budget.GlobalDailyPromptTokens = budget.DailyPromptTokens
	}
	if budget.GlobalDailyRequests < budget.DailyRequests ||
		budget.GlobalDailyPromptTokens < budget.DailyPromptTokens {
		return "", false, errors.New("global embedding budget below tenant budget")
	}
	id, err := leaseID()
	if err != nil {
		return "", false, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()
	// Acquire the shared model lock before the tenant lock everywhere. This
	// serializes both global and tenant admission across replicas without deadlock.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`,
		s.namespace+"\n"+model); err != nil {
		return "", false, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`,
		s.namespace+"\n"+tenant+"\n"+model); err != nil {
		return "", false, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.embedding_reservations
WHERE namespace=$1 AND model=$2 AND expires_at<=now()`,
		s.namespace, model); err != nil {
		return "", false, err
	}
	var requests, used, reserved int64
	err = tx.QueryRowContext(ctx, `SELECT
 COALESCE((SELECT requests FROM json_schema.embedding_usage
  WHERE namespace=$1 AND tenant=$2 AND model=$3 AND day=current_date),0),
 COALESCE((SELECT prompt_tokens FROM json_schema.embedding_usage
  WHERE namespace=$1 AND tenant=$2 AND model=$3 AND day=current_date),0),
 COALESCE((SELECT sum(reserved_tokens) FROM json_schema.embedding_reservations
  WHERE namespace=$1 AND tenant=$2 AND model=$3 AND day=current_date AND expires_at>now()),0)`,
		s.namespace, tenant, model).Scan(&requests, &used, &reserved)
	if err != nil {
		return "", false, err
	}
	var active int64
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.embedding_reservations
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND day=current_date AND expires_at>now()`,
		s.namespace, tenant, model).Scan(&active); err != nil {
		return "", false, err
	}
	tenantAllowed := requests < budget.DailyRequests &&
		active < budget.DailyRequests-requests &&
		used <= budget.DailyPromptTokens &&
		tokens <= budget.DailyPromptTokens-used &&
		reserved <= budget.DailyPromptTokens-used-tokens
	var globalRequests, globalUsed, globalReserved, globalActive int64
	err = tx.QueryRowContext(ctx, `SELECT
 COALESCE((SELECT sum(requests) FROM json_schema.embedding_usage
  WHERE namespace=$1 AND model=$2 AND day=current_date),0),
 COALESCE((SELECT sum(prompt_tokens) FROM json_schema.embedding_usage
  WHERE namespace=$1 AND model=$2 AND day=current_date),0),
 COALESCE((SELECT sum(reserved_tokens) FROM json_schema.embedding_reservations
  WHERE namespace=$1 AND model=$2 AND day=current_date AND expires_at>now()),0),
 COALESCE((SELECT count(*) FROM json_schema.embedding_reservations
  WHERE namespace=$1 AND model=$2 AND day=current_date AND expires_at>now()),0)`,
		s.namespace, model).Scan(&globalRequests, &globalUsed, &globalReserved, &globalActive)
	if err != nil {
		return "", false, err
	}
	globalAllowed := globalRequests < budget.GlobalDailyRequests &&
		globalActive < budget.GlobalDailyRequests-globalRequests &&
		globalUsed <= budget.GlobalDailyPromptTokens &&
		tokens <= budget.GlobalDailyPromptTokens-globalUsed &&
		globalReserved <= budget.GlobalDailyPromptTokens-globalUsed-tokens
	allowed := tenantAllowed && globalAllowed
	if allowed {
		_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.embedding_reservations
(namespace,tenant,model,reservation,reserved_tokens,expires_at)
VALUES($1,$2,$3,$4,$5,now()+$6::interval)`,
			s.namespace, tenant, model, id, tokens, ttl.String())
		if err != nil {
			return "", false, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.embedding_budget_state
(namespace,tenant,model,day,exhausted) VALUES($1,$2,$3,current_date,$4)
ON CONFLICT(namespace,tenant,model) DO UPDATE SET day=current_date,exhausted=excluded.exhausted`,
		s.namespace, tenant, model, !allowed)
	if err != nil {
		return "", false, err
	}
	if err = tx.Commit(); err != nil {
		return "", false, err
	}
	if !allowed {
		return "", false, nil
	}
	return id, true, nil
}

func (s *Store) Release(ctx context.Context, tenant, model, reservation string) error {
	if tenant == "" || model == "" || reservation == "" {
		return errors.New("invalid embedding reservation release")
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM json_schema.embedding_reservations
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND reservation=$4`,
		s.namespace, tenant, model, reservation)
	return err
}

func (s *Store) RecordUsage(ctx context.Context, tenant, model string, promptTokens int) error {
	if tenant == "" || model == "" || promptTokens < 0 {
		return errors.New("invalid embedding usage")
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO json_schema.embedding_usage
(namespace,tenant,model,day,requests,prompt_tokens) VALUES($1,$2,$3,current_date,1,$4)
ON CONFLICT(namespace,tenant,model,day) DO UPDATE SET
 requests=embedding_usage.requests+1,
 prompt_tokens=embedding_usage.prompt_tokens+excluded.prompt_tokens`,
		s.namespace, tenant, model, promptTokens)
	return err
}

func (s *Store) Claim(ctx context.Context, tenant, model string, limit int, lease time.Duration) ([]metanav.ClaimedJob, error) {
	if tenant == "" || model == "" || limit < 1 || limit > 64 || lease < time.Second || lease > 10*time.Minute {
		return nil, errors.New("invalid embedding claim")
	}
	id, err := leaseID()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `UPDATE json_schema.embedding_jobs SET
 lease=$4,lease_until=now()+$5::interval,attempts=attempts+1,updated_at=now()
WHERE (namespace,tenant,model,digest) IN (
 SELECT namespace,tenant,model,digest FROM json_schema.embedding_jobs
 WHERE namespace=$1 AND tenant=$2 AND model=$3 AND not_before<=now()
  AND (lease='' OR lease_until<now())
 ORDER BY priority,digest LIMIT $6 FOR UPDATE SKIP LOCKED
) RETURNING digest,text,priority`, s.namespace, tenant, model, id, lease.String(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []metanav.ClaimedJob
	for rows.Next() {
		var job metanav.ClaimedJob
		if err = rows.Scan(&job.Digest, &job.Text, &job.Priority); err != nil {
			return nil, err
		}
		job.Tenant, job.Model, job.Lease = tenant, model, id
		out = append(out, job)
	}
	return out, rows.Err()
}

func vectorLiteral(values []float32) (string, error) {
	if len(values) < 1 || len(values) > 4096 {
		return "", errors.New("invalid embedding dimensions")
	}
	var out strings.Builder
	out.WriteByte('[')
	for i, value := range values {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return "", errors.New("invalid embedding value")
		}
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(strconv.FormatFloat(float64(value), 'g', -1, 32))
	}
	out.WriteByte(']')
	return out.String(), nil
}

func (s *Store) Complete(ctx context.Context, tenant, model string, jobs []metanav.ClaimedJob, result metanav.ProviderResult) error {
	if tenant == "" || model == "" || len(jobs) < 1 || len(jobs) != len(result.Vectors) ||
		result.Usage.PromptTokens < 0 {
		return errors.New("invalid embedding completion")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, job := range jobs {
		vector := result.Vectors[i]
		if vector.ID != job.Digest || job.Tenant != tenant || job.Model != model || job.Lease == "" {
			return errors.New("embedding completion mismatch")
		}
		literal, err := vectorLiteral(vector.Values)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO json_schema.embedding_vectors
(namespace,tenant,model,digest,dimensions,embedding,prompt_tokens)
VALUES($1,$2,$3,$4,$5,$6::vector,$7)
ON CONFLICT(namespace,tenant,model,digest) DO NOTHING`,
			s.namespace, tenant, model, job.Digest, len(vector.Values), literal, 0)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n > 1 {
			return errors.New("embedding vector completion failed")
		}
		res, err = tx.ExecContext(ctx, `DELETE FROM json_schema.embedding_jobs
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND digest=$4 AND lease=$5`,
			s.namespace, tenant, model, job.Digest, job.Lease)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return errors.New("embedding lease lost")
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.embedding_usage
(namespace,tenant,model,day,requests,prompt_tokens) VALUES($1,$2,$3,current_date,1,$4)
ON CONFLICT(namespace,tenant,model,day) DO UPDATE SET
 requests=embedding_usage.requests+1,
 prompt_tokens=embedding_usage.prompt_tokens+excluded.prompt_tokens`,
		s.namespace, tenant, model, result.Usage.PromptTokens)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Retry(ctx context.Context, tenant, model string, jobs []metanav.ClaimedJob, notBefore time.Time) error {
	for _, job := range jobs {
		if job.Tenant != tenant || job.Model != model || job.Lease == "" {
			return errors.New("invalid embedding retry")
		}
		res, err := s.db.ExecContext(ctx, `UPDATE json_schema.embedding_jobs SET
 lease='',lease_until=NULL,not_before=$6,updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND model=$3 AND digest=$4 AND lease=$5`,
			s.namespace, tenant, model, job.Digest, job.Lease, notBefore.UTC())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return errors.New("embedding retry lease lost")
		}
	}
	return nil
}

var _ metanav.WorkStore = (*Store)(nil)
var _ metanav.BudgetStore = (*Store)(nil)
