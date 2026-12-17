package lakerecords

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

var (
	ErrExpired          = errors.New("operation token expired; do not retry as a new operation")
	ErrInvalidOperation = errors.New("invalid operation token")
)

// AdmissionPolicy limits each collection, not the whole deployment. ReceiptTTL
// bounds retry admission, not publication: accepted pending work never expires.
type AdmissionPolicy struct {
	PendingRecords int
	PendingBytes   int64
	Receipts       int
	ReceiptTTL     time.Duration
	CleanupBatch   int
}

func DefaultAdmissionPolicy() AdmissionPolicy {
	return AdmissionPolicy{MaxPendingRecords, MaxPendingBytes, MaxReceiptRecords, 24 * time.Hour, 128}
}

func (p AdmissionPolicy) validate() error {
	if p.PendingRecords < 1 || p.PendingRecords > math.MaxInt32 || p.PendingBytes < 1 || p.PendingBytes > 1<<50 || p.Receipts < 1 || p.Receipts > math.MaxInt32 || p.ReceiptTTL < time.Second || p.ReceiptTTL > 30*24*time.Hour || p.CleanupBatch < 1 || p.CleanupBatch > 4096 {
		return errors.New("invalid admission policy")
	}
	return nil
}

// Configure changes future admission/issuance only. Lowering a cap never evicts
// accepted work or shortens issued tokens. All workers read the durable policy.
func (a *Admission) Configure(ctx context.Context, p AdmissionPolicy) error {
	if err := p.validate(); err != nil {
		return err
	}
	r, err := a.control.ExecContext(ctx, `UPDATE lake_admission.policy SET pending_limit=$2,byte_limit=$3,receipt_limit=$4,ttl_us=$5,cleanup_batch=$6 WHERE namespace=$1`, a.namespace, p.PendingRecords, p.PendingBytes, p.Receipts, p.ReceiptTTL.Microseconds(), p.CleanupBatch)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n != 1 {
		return ErrEvidence
	}
	return err
}

type policyState struct {
	AdmissionPolicy
	secret []byte
	now    time.Time
}

type policyReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// A correctly signed server token can appear future-issued if the database wall
// clock moves backwards. Keep validation strict; admission may wait briefly and
// retry the SAME operation after its failed transaction has rolled back.
type operationClockBehind struct{ delay time.Duration }

func (e *operationClockBehind) Error() string {
	return fmt.Sprintf("%v: issuance is %d microseconds ahead of policy clock", ErrInvalidOperation, e.delay.Microseconds())
}
func (e *operationClockBehind) Unwrap() error { return ErrInvalidOperation }

func (a *Admission) policy(ctx context.Context, q policyReader) (policyState, error) {
	var p policyState
	var micros int64
	err := q.QueryRowContext(ctx, `SELECT pending_limit,byte_limit,receipt_limit,ttl_us,cleanup_batch,secret,GREATEST(clock_timestamp(),retired_before) FROM lake_admission.policy WHERE namespace=$1`, a.namespace).Scan(&p.PendingRecords, &p.PendingBytes, &p.Receipts, &micros, &p.CleanupBatch, &p.secret, &p.now)
	if err != nil {
		return p, err
	}
	if micros < 1e6 || micros > (30*24*time.Hour).Microseconds() || len(p.secret) != 32 {
		return p, ErrEvidence
	}
	p.ReceiptTTL = time.Duration(micros) * time.Microsecond
	return p, p.validate()
}

func operationMAC(secret []byte, namespace string, key jsonprofile.RecordKey, body string) []byte {
	data, _ := json.Marshal([]string{namespace, key.TenantID, key.CollectionID, key.RecordID, body})
	h := hmac.New(sha256.New, secret)
	h.Write(data)
	return h.Sum(nil)
}

// IssueOperation returns an opaque record-bound retry token. Issuance stores no
// receipt. Clients must persist/reuse this token until completion, never mint a
// new token automatically after an unknown outcome or an expiry error.
func (a *Admission) IssueOperation(ctx context.Context, key jsonprofile.RecordKey) (string, error) {
	if err := a.store.validate(Mutation{Key: key, OperationID: "validate", Delete: true}); err != nil {
		return "", err
	}
	p, err := a.policy(ctx, a.control)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, 16)
	if _, err = rand.Read(nonce); err != nil {
		return "", err
	}
	body := fmt.Sprintf("lq1.%d.%d.%s", p.now.UnixMicro(), p.now.Add(p.ReceiptTTL).UnixMicro(), hex.EncodeToString(nonce))
	return body + "." + hex.EncodeToString(operationMAC(p.secret, a.namespace, key, body)), nil
}

func (a *Admission) tokenExpiry(p policyState, key jsonprofile.RecordKey, op string) (time.Time, error) {
	parts := strings.Split(op, ".")
	if len(parts) != 5 || parts[0] != "lq1" {
		return time.Time{}, ErrInvalidOperation
	}
	issued, e1 := strconv.ParseInt(parts[1], 10, 64)
	expires, e2 := strconv.ParseInt(parts[2], 10, 64)
	nonce, e3 := hex.DecodeString(parts[3])
	sig, e4 := hex.DecodeString(parts[4])
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || len(nonce) != 16 || issued < 0 || expires <= issued || expires-issued > (30*24*time.Hour).Microseconds() || !hmac.Equal(sig, operationMAC(p.secret, a.namespace, key, strings.Join(parts[:4], "."))) {
		return time.Time{}, ErrInvalidOperation
	}
	expiry := time.UnixMicro(expires).UTC()
	if !expiry.After(p.now) {
		return expiry, ErrExpired
	}
	if issued > p.now.UnixMicro() {
		// No token, nonce, signature or secret is exposed. Rejection semantics
		// are unchanged; this distinguishes clock order from binding failures.
		delta := issued - p.now.UnixMicro()
		// Do not overflow time.Duration for a malformed signed timestamp.
		if delta > int64(time.Second/time.Microsecond) {
			return time.Time{}, ErrInvalidOperation
		}
		return time.Time{}, &operationClockBehind{delay: time.Duration(delta) * time.Microsecond}
	}
	return expiry, nil
}

// Validate against one policy-clock observation. A batch can contain several
// future-issued tokens after clock rollback: waiting for only its first token
// can exhaust Submit's bounded retry budget before the latest issuance. Do not
// grant clock grace, extend expiry, or hide a malformed/expired token behind a
// retryable clock error. Callers omit retained legacy unsigned receipts.
func (a *Admission) batchTokenExpiries(p policyState, signed []Mutation) ([]time.Time, error) {
	expiries := make([]time.Time, len(signed))
	var delay time.Duration
	for i, m := range signed {
		expiry, err := a.tokenExpiry(p, m.Key, m.OperationID)
		var behind *operationClockBehind
		if errors.As(err, &behind) {
			delay = max(delay, behind.delay)
			continue
		}
		if err != nil {
			return nil, err
		}
		expiries[i] = expiry
	}
	if delay > 0 {
		return nil, &operationClockBehind{delay: delay}
	}
	return expiries, nil
}

// RetireReceipts performs one bounded control-only cleanup. A durable monotonic
// watermark prevents deleted tokens from becoming admissible after clock rollback.
// Pending work, record heads and legacy unsigned receipts are never removed here.
func (a *Admission) RetireReceipts(ctx context.Context) (int, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var limit int
	var cutoff time.Time
	err = tx.QueryRowContext(ctx, `SELECT cleanup_batch,GREATEST(clock_timestamp(),retired_before) FROM lake_admission.policy WHERE namespace=$1 FOR UPDATE`, a.namespace).Scan(&limit, &cutoff)
	if err != nil {
		return 0, err
	}
	if limit < 1 || limit > 4096 {
		return 0, ErrEvidence
	}
	rows, err := tx.QueryContext(ctx, `SELECT seq,scope FROM lake_admission.receipts WHERE namespace=$1 AND complete AND expires_at<=$2 ORDER BY expires_at,seq LIMIT $3`, a.namespace, cutoff, limit)
	if err != nil {
		return 0, err
	}
	var seqs []int64
	counts := map[string]int{}
	for rows.Next() {
		var seq int64
		var scope string
		if err = rows.Scan(&seq, &scope); err != nil {
			rows.Close()
			return 0, err
		}
		seqs = append(seqs, seq)
		counts[scope]++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(seqs) == 0 {
		return 0, nil
	}
	// Lock collections in a stable order before deleting receipts. Submit reads
	// the policy after taking the same collection lock, never before waiting.
	scopes := make([]string, 0, len(counts))
	for scope := range counts {
		scopes = append(scopes, scope)
	}
	sort.Strings(scopes)
	for _, scope := range scopes {
		r, e := tx.ExecContext(ctx, `UPDATE lake_admission.collections SET receipts=receipts-$3 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, counts[scope])
		if e != nil {
			return 0, e
		}
		if n, e := r.RowsAffected(); e != nil || n != 1 {
			return 0, ErrEvidence
		}
	}
	r, err := tx.ExecContext(ctx, `DELETE FROM lake_admission.receipts WHERE namespace=$1 AND seq=ANY($2::bigint[]) AND complete AND expires_at<=$3`, a.namespace, seqs, cutoff)
	if err != nil {
		return 0, err
	}
	if n, e := r.RowsAffected(); e != nil || n != int64(len(seqs)) {
		return 0, ErrEvidence
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.policy SET retired_before=$2 WHERE namespace=$1`, a.namespace, cutoff)
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return len(seqs), nil
}

// This migration is explicit, transactional and serialized, preserving existing
// receipt history. Never assign artificial expiry to old opaque operation IDs.
func (a *Admission) initAdmission(ctx context.Context) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(730199620124)`); err != nil {
		return err
	}
	// The marker commits with DDL, never before it. Repeated IF NOT EXISTS
	// statements still lock active tables; identical replicas must skip them.
	if _, err = tx.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS lake_admission;
CREATE TABLE IF NOT EXISTS lake_admission.definitions(name TEXT PRIMARY KEY, digest TEXT NOT NULL);`); err != nil {
		return err
	}
	digest := admissionDefinitionDigest()
	var previous string
	err = tx.QueryRowContext(ctx, `SELECT digest FROM lake_admission.definitions WHERE name='admission'`).Scan(&previous)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if previous != digest {
		if err = initAdmissionDefinition(ctx, tx); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.definitions(name,digest) VALUES('admission',$1) ON CONFLICT(name) DO UPDATE SET digest=excluded.digest`, digest); err != nil {
			return err
		}
	}
	secret := make([]byte, 32)
	if _, err = rand.Read(secret); err != nil {
		return err
	}
	p := DefaultAdmissionPolicy()
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.policy(namespace,secret,pending_limit,byte_limit,receipt_limit,ttl_us,cleanup_batch) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`, a.namespace, secret, p.PendingRecords, p.PendingBytes, p.Receipts, p.ReceiptTTL.Microseconds(), p.CleanupBatch)
	if err != nil {
		return err
	}
	return tx.Commit()
}

const admissionPolicyDDL = `CREATE TABLE IF NOT EXISTS lake_admission.migrations(version INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS lake_admission.policy (
 namespace TEXT PRIMARY KEY, secret BYTEA NOT NULL CHECK(octet_length(secret)=32),
 pending_limit INTEGER NOT NULL, byte_limit BIGINT NOT NULL, receipt_limit INTEGER NOT NULL,
 ttl_us BIGINT NOT NULL, cleanup_batch INTEGER NOT NULL,
 retired_before TIMESTAMPTZ NOT NULL DEFAULT '-infinity'
);`

func admissionDefinitionDigest() string {
	// Bump the procedural migration suffix when adding a numbered migration.
	return hashString(admissionDDL + mutationIdentityDDL + schemaMetadataCacheDDL + schemaWorkDDL + schemaInventoryDDL + fieldValueWorkDDL + membershipProjectionDDL + countSummaryRetirementDDL + countSummaryProjectionDDL + countSummaryTrinoDDL + countSummarySourceEpochDDL + metadataContentIdentityDDL + countSummaryCompatDDL + countRuntimeMutationSchemaFingerprint() + projectionArtifactDDL + maintenanceDDL + maintenanceSelectionDDL + queryProtectionDDL + trinoQueryDDL + recordCursorDDL + mutationProtectionDDL + cleanupDDL + admissionPolicyDDL + "numbered-migrations:1,2,3")
}

func initAdmissionDefinition(ctx context.Context, tx *sql.Tx) error {
	var err error
	if _, err = tx.ExecContext(ctx, countSummaryRetirementDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, admissionDDL+mutationIdentityDDL+schemaMetadataCacheDDL+schemaWorkDDL+schemaInventoryDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, fieldValueWorkDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, membershipProjectionDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, countSummaryProjectionDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, countSummaryTrinoDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, countSummarySourceEpochDDL+metadataContentIdentityDDL+countSummaryCompatDDL); err != nil {
		return err
	}
	if err = installCountRuntimeMutationFences(ctx, tx); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, projectionArtifactDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, maintenanceDDL+maintenanceSelectionDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, queryProtectionDDL+trinoQueryDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, recordCursorDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, mutationProtectionDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, cleanupDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, admissionPolicyDDL); err != nil {
		return err
	}
	var applied bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.migrations WHERE version=1)`).Scan(&applied); err != nil {
		return err
	}
	if !applied {
		_, err = tx.ExecContext(ctx, `ALTER TABLE lake_admission.receipts ADD COLUMN expires_at TIMESTAMPTZ;
CREATE INDEX lake_admission_expiry ON lake_admission.receipts(namespace,expires_at,seq) WHERE complete AND expires_at IS NOT NULL;
ALTER TABLE lake_admission.collections DROP CONSTRAINT collections_pending_check, DROP CONSTRAINT collections_pending_bytes_check, DROP CONSTRAINT collections_receipts_check;
ALTER TABLE lake_admission.collections ADD CHECK(pending>=0), ADD CHECK(pending_bytes>=0), ADD CHECK(receipts>=0);
INSERT INTO lake_admission.migrations VALUES(1);`)
		if err != nil {
			return err
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.migrations WHERE version=2)`).Scan(&applied); err != nil {
		return err
	}
	if !applied {
		_, err = tx.ExecContext(ctx, `ALTER TABLE lake_admission.heads
 ADD COLUMN published_revision BIGINT NOT NULL DEFAULT 0,
 ADD COLUMN payload_revision BIGINT NOT NULL DEFAULT 0;
ALTER TABLE lake_admission.receipts ADD COLUMN payload_revision BIGINT,
 ADD COLUMN unchanged BOOLEAN, ADD COLUMN lake_operation_id TEXT;
UPDATE lake_admission.receipts SET payload_revision=revision,unchanged=false,lake_operation_id=operation_id WHERE complete;
UPDATE lake_admission.heads h SET published_revision=r.revision,payload_revision=r.revision
 FROM (SELECT namespace,scope,record_hash,max(revision) AS revision FROM lake_admission.receipts WHERE complete GROUP BY namespace,scope,record_hash) r
 WHERE h.namespace=r.namespace AND h.scope=r.scope AND h.record_hash=r.record_hash;
ALTER TABLE lake_admission.heads ADD CHECK(payload_revision>=0 AND published_revision>=payload_revision AND admitted_revision>=published_revision);
ALTER TABLE lake_admission.receipts ADD CHECK((payload_revision IS NULL AND unchanged IS NULL AND lake_operation_id IS NULL) OR (payload_revision>0 AND unchanged IS NOT NULL AND lake_operation_id IS NOT NULL));
INSERT INTO lake_admission.migrations VALUES(2);`)
		if err != nil {
			return err
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.migrations WHERE version=3)`).Scan(&applied); err != nil {
		return err
	}
	if !applied {
		const formerDefaultBytes = 16 << 20
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.policy SET byte_limit=$1 WHERE byte_limit=$2`, MaxPendingBytes, formerDefaultBytes); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.migrations VALUES(3)`); err != nil {
			return err
		}
	}
	return nil
}
