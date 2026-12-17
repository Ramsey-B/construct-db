package trino

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

var ErrSummaryFence = errors.New("Trino summary ownership unavailable or stale")
var ErrSummaryUnknown = errors.New("Trino summary write outcome unresolved")
var ErrSummaryPlanBudget = errors.New("Trino summary statement exceeds submission budget")

// SummaryJournalDDL is provisioned with application control metadata. Bulk data
// and execution output remain in Iceberg. Jobs retain their binding after lease
// expiry; an expired worker lease is NOT permission to release a source pin.
const SummaryJournalDDL = `CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_jobs (
 namespace TEXT NOT NULL, id TEXT NOT NULL, binding TEXT NOT NULL,
 fence BIGINT NOT NULL DEFAULT 0, lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(namespace,id)
);
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_operations (
 namespace TEXT NOT NULL, job TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 5),
 statement_hash TEXT NOT NULL CHECK(length(statement_hash)=64),
 query_id TEXT NOT NULL DEFAULT '', result JSONB,
 PRIMARY KEY(namespace,job,ordinal),
 FOREIGN KEY(namespace,job) REFERENCES lake_admission.trino_summary_jobs(namespace,id)
);
ALTER TABLE lake_admission.trino_summary_jobs ADD COLUMN IF NOT EXISTS retirement TEXT NOT NULL DEFAULT 'active'
 CHECK(retirement IN ('active','retiring','quiescent'));
ALTER TABLE lake_admission.trino_summary_jobs ADD COLUMN IF NOT EXISTS retirement_safe BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE lake_admission.trino_summary_operations ADD COLUMN IF NOT EXISTS terminal JSONB;
ALTER TABLE lake_admission.trino_summary_operations ADD COLUMN IF NOT EXISTS queued_registration BOOLEAN NOT NULL DEFAULT false;
`

// EnrollSummaryJob must share the transaction which admits/protects the source.
// binding is an immutable source+plan proof, not an arbitrary worker request ID.
func EnrollSummaryJob(ctx context.Context, tx *sql.Tx, namespace, id, binding string) error {
	if namespace == "" || !hexProof(id) || !hexProof(binding) {
		return ErrSummaryFence
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_jobs(namespace,id,binding,retirement_safe)
 VALUES($1,$2,$3,true) ON CONFLICT DO NOTHING`, namespace, id, binding)
	if err != nil {
		return err
	}
	var stored, retirement string
	if err = tx.QueryRowContext(ctx, `SELECT binding,retirement FROM lake_admission.trino_summary_jobs
 WHERE namespace=$1 AND id=$2 FOR UPDATE`, namespace, id).Scan(&stored, &retirement); err != nil {
		return err
	}
	if stored != binding || retirement != "active" {
		return ErrSummaryFence
	}
	return nil
}

type SummaryJournal struct {
	db                     *sql.DB
	namespace, id, binding string
	fence                  int64
}

// ClaimSummaryJob returns a fenced worker handle. A claimant never clears prior
// intents or query identities. Use a finite lease longer than this run's deadline;
// recovery can claim after expiry without trusting the old worker to have died.
func ClaimSummaryJob(ctx context.Context, db *sql.DB, namespace, id, binding string, lease time.Duration) (*SummaryJournal, error) {
	if db == nil || namespace == "" || !hexProof(id) || !hexProof(binding) || lease < time.Second || lease > 10*time.Minute {
		return nil, ErrSummaryFence
	}
	j := &SummaryJournal{db: db, namespace: namespace, id: id, binding: binding}
	err := db.QueryRowContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET fence=fence+1,
 lease_until=clock_timestamp()+$4*interval '1 millisecond'
 WHERE namespace=$1 AND id=$2 AND binding=$3 AND retirement='active' AND lease_until<=clock_timestamp() RETURNING fence`, namespace, id, binding, lease.Milliseconds()).Scan(&j.fence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrSummaryFence
	}
	return j, err
}

// Release gives up worker ownership only. In particular it does not release
// source protection or authorize deletion of any possibly in-flight output.
func (j *SummaryJournal) Release(ctx context.Context) error {
	r, err := j.db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET lease_until='-infinity'
 WHERE namespace=$1 AND id=$2 AND fence=$3`, j.namespace, j.id, j.fence)
	return journalAffected(r, err)
}

// Renew extends a live worker lease without reviving an expired owner. A host
// may renew bounded leases during long analytical jobs; ten minutes is a lease
// bound, not a data-size or total job-duration limit.
func (j *SummaryJournal) Renew(ctx context.Context, lease time.Duration) error {
	if lease < time.Second || lease > 10*time.Minute {
		return ErrSummaryFence
	}
	r, err := j.db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET lease_until=clock_timestamp()+$4*interval '1 millisecond'
 WHERE namespace=$1 AND id=$2 AND fence=$3 AND retirement='active' AND lease_until>clock_timestamp()`, j.namespace, j.id, j.fence, lease.Milliseconds())
	return journalAffected(r, err)
}

func (j *SummaryJournal) Matches(namespace, id, binding string) bool {
	return j != nil && j.namespace == namespace && j.id == id && j.binding == binding
}

// WithCompleted locks the same fenced job as execution and publication. The
// caller may atomically publish its existing descriptor in this transaction.
// It must still verify source coverage and catalog/output identity itself.
func (j *SummaryJournal) WithCompleted(ctx context.Context, publish func(*sql.Tx, []Result) error) error {
	return j.withCompleted(ctx, 6, publish)
}

// WithAssemblyCompleted requires the two assembly writes and, if enrolled, both
// history-maintenance receipts. Only the write pair reaches the checkpoint.
func (j *SummaryJournal) WithAssemblyCompleted(ctx context.Context, complete func(*sql.Tx, []Result) error) error {
	return j.withCompleted(ctx, 2, complete)
}

func (j *SummaryJournal) withCompleted(ctx context.Context, count int, publish func(*sql.Tx, []Result) error) error {
	if publish == nil {
		return ErrSummaryFence
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx); err != nil {
		return err
	}
	wantCount := count
	if count == 2 {
		var history bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND ordinal>=2)`, j.namespace, j.id).Scan(&history); err != nil {
			return err
		}
		if history {
			wantCount = 4
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT ordinal,result FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND result IS NOT NULL ORDER BY ordinal`, j.namespace, j.id)
	if err != nil {
		return err
	}
	var receipts []Result
	for rows.Next() {
		var ordinal int
		var wire []byte
		var r Result
		if err = rows.Scan(&ordinal, &wire); err != nil {
			rows.Close()
			return err
		}
		if ordinal != len(receipts) || len(wire) > 65536 || json.Unmarshal(wire, &r) != nil {
			rows.Close()
			return ErrSummaryFence
		}
		receipts = append(receipts, r)
	}
	err = errors.Join(rows.Err(), rows.Close())
	if err != nil {
		return err
	}
	if len(receipts) != wantCount {
		return ErrSummaryFence
	}
	if err = publish(tx, receipts[:count]); err != nil {
		return err
	}
	return tx.Commit()
}

func (j *SummaryJournal) OwnerMarker(ordinal int) string {
	return SummaryOwnerMarker(j.id, j.binding, ordinal)
}

// SummaryOwnerMarker also permits a retired job's owner to verify its outputs
// without reclaiming the permanently fenced execution lease.
func SummaryOwnerMarker(id, binding string, ordinal int) string {
	return "jsonstorage-summary:" + sqlDigest(id+":"+binding+":"+fmt.Sprint(ordinal))
}

func (j *SummaryJournal) lock(ctx context.Context, tx *sql.Tx) error {
	var fence int64
	err := tx.QueryRowContext(ctx, `SELECT fence FROM lake_admission.trino_summary_jobs
 WHERE namespace=$1 AND id=$2 AND binding=$3 AND fence=$4 AND retirement='active' AND lease_until>clock_timestamp() FOR UPDATE`,
		j.namespace, j.id, j.binding, j.fence).Scan(&fence)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSummaryFence
	}
	return err
}

type summaryOperation struct {
	Fresh   bool
	QueryID string
	Result  *Result
}

func (j *SummaryJournal) beginWithRegistration(ctx context.Context, ordinal int, statement string, queued bool) (out summaryOperation, err error) {
	if ordinal < 0 || ordinal > 5 {
		return out, ErrSummaryFence
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx); err != nil {
		return out, err
	}
	var complete int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_operations
 WHERE namespace=$1 AND job=$2 AND ordinal<$3 AND result IS NOT NULL`, j.namespace, j.id, ordinal).Scan(&complete); err != nil {
		return out, err
	}
	if complete != ordinal {
		return out, ErrSummaryFence
	}
	var hash string
	var wire []byte
	err = tx.QueryRowContext(ctx, `SELECT statement_hash,query_id,result FROM lake_admission.trino_summary_operations
 WHERE namespace=$1 AND job=$2 AND ordinal=$3`, j.namespace, j.id, ordinal).Scan(&hash, &out.QueryID, &wire)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_operations(namespace,job,ordinal,statement_hash,queued_registration)
 VALUES($1,$2,$3,$4,$5)`, j.namespace, j.id, ordinal, sqlDigest(statement), queued)
		out.Fresh = true
	} else if err == nil {
		if hash != sqlDigest(statement) {
			return out, ErrSummaryFence
		}
		if len(wire) > 0 {
			if err = json.Unmarshal(wire, &out.Result); err != nil {
				return out, err
			}
			if out.Result == nil {
				return out, ErrSummaryFence
			}
		}
	}
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func (j *SummaryJournal) observe(ctx context.Context, ordinal int, id string) error {
	if id == "" || len(id) > 256 {
		return ErrSummaryFence
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_operations SET query_id=$4
 WHERE namespace=$1 AND job=$2 AND ordinal=$3 AND result IS NULL AND (query_id='' OR query_id=$4)`, j.namespace, j.id, ordinal, id)
	if err = journalAffected(r, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (j *SummaryJournal) complete(ctx context.Context, ordinal int, result Result) error {
	wire, err := json.Marshal(result)
	if err != nil || len(wire) > 65536 {
		return errors.New("summary receipt exceeds control budget")
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_operations SET result=$4::jsonb
 WHERE namespace=$1 AND job=$2 AND ordinal=$3 AND result IS NULL`, j.namespace, j.id, ordinal, wire)
	if err = journalAffected(r, err); err != nil {
		return err
	}
	return tx.Commit()
}

func journalAffected(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrSummaryFence
	}
	return nil
}
func sqlDigest(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func hexProof(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == 32 && len(s) == 64
}

// SummaryBinding is persisted before admission. Changing inputs, scope, outputs
// or compiled semantics changes the binding rather than reusing an old receipt.
func SummaryBinding(in SummaryInput, stage SummaryStage, sourceProof string) (string, error) {
	if !hexProof(sourceProof) {
		return "", ErrSummaryFence
	}
	statements, err := summaryStatements(in, stage)
	if err != nil {
		return "", err
	}
	for _, statement := range statements {
		// Leave room for the ownership comment injected at submission.
		if len(statement) > (1<<20)-256 {
			return "", ErrSummaryPlanBudget
		}
	}
	in.Sources = append([]SummarySource(nil), in.Sources...)
	sort.Slice(in.Sources, func(i, j int) bool {
		if in.Scopes != nil {
			a, b := in.Sources[i], in.Sources[j]
			an, _ := a.Table.sql()
			bn, _ := b.Table.sql()
			if an != bn {
				return an < bn
			}
			return a.SnapshotID < b.SnapshotID
		}
		return in.Sources[i].Collection < in.Sources[j].Collection
	})
	wire, err := json.Marshal([]any{"trino-summary-journal-v2", in, stage, sourceProof, statements})
	if err != nil {
		return "", err
	}
	return sqlDigest(string(wire)), nil
}

// SummaryRecovery resolves CTAS from authoritative catalog metadata, not query
// history or table existence alone. It must verify the exact ownership marker,
// one committed snapshot and expected schema. An absent table is unresolved, not
// permission to resubmit. No corpus-sized query results cross this port.
type SummaryRecovery func(context.Context, TableName, string) (Result, error)

type JournaledSummaryClient struct {
	client     summaryQueryer
	journal    *SummaryJournal
	recover    SummaryRecovery
	statements []string
	tables     map[int]TableName
}

func NewJournaledSummaryClient(client summaryQueryer, journal *SummaryJournal, in SummaryInput, stage SummaryStage, sourceProof string, recover SummaryRecovery) (*JournaledSummaryClient, error) {
	binding, err := SummaryBinding(in, stage, sourceProof)
	if err != nil {
		return nil, err
	}
	if client == nil || journal == nil || journal.binding != binding || journal.namespace != in.Namespace || recover == nil {
		return nil, ErrSummaryFence
	}
	statements, _ := summaryStatements(in, stage)
	for _, t := range []TableName{stage.Values, stage.Fields} {
		name, _ := t.sql()
		statements = append(statements, `SELECT snapshot_id FROM `+name[:len(name)-1]+`$snapshots"`)
	}
	return &JournaledSummaryClient{client, journal, recover, statements, map[int]TableName{0: stage.Members, 2: stage.Values, 3: stage.Fields}}, nil
}

func (c *JournaledSummaryClient) QueryObserved(ctx context.Context, statement string, observe func(string) error) (out Result, err error) {
	ordinal := -1
	for i, s := range c.statements {
		if s == statement {
			ordinal = i
			break
		}
	}
	if ordinal < 0 {
		return out, ErrSummaryFence
	}
	op, err := c.journal.beginForClient(ctx, ordinal, statement, c.client)
	if err != nil {
		return out, err
	}
	if op.Result != nil {
		return *op.Result, nil
	}
	table, write := c.tables[ordinal]
	// Reusing an old read query ID for a new SELECT would hide a live reader
	// from retirement. An unresolved operation is reconciled or retired, never
	// resubmitted under the previous operation identity, including reads.
	if !op.Fresh && !write {
		return out, ErrSummaryUnknown
	}
	marker := c.journal.OwnerMarker(ordinal)
	if !op.Fresh && write {
		out, err = c.recover(ctx, table, marker)
		if err != nil {
			return out, errors.Join(ErrSummaryUnknown, err)
		}
		// Catalog commit proof is distinct from a successful HTTP response.
		out.ID = op.QueryID
		out.Reconciled = true
	} else {
		if write {
			name, _ := table.sql()
			prefix := "CREATE TABLE " + name
			statement = prefix + " COMMENT " + literal(marker) + statement[len(prefix):]
		}
		out, err = c.client.QueryObserved(ctx, statement, func(id string) error {
			if e := c.journal.observe(ctx, ordinal, id); e != nil {
				return e
			}
			if observe != nil {
				return observe(id)
			}
			return nil
		})
		if err != nil {
			return out, err
		}
	}
	if ordinal == 1 || ordinal >= 4 {
		n, e := singleInt(out)
		if e != nil || ordinal == 1 && n != 0 || ordinal >= 4 && n <= 0 {
			return out, errors.New("invalid summary validation or snapshot result")
		}
	}
	if err = c.journal.complete(ctx, ordinal, out); err != nil {
		return out, err
	}
	return out, nil
}
