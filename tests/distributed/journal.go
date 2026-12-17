package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// Qualification-only state machine. One outstanding statement per domain;
// an uncertain submission never times out into a new owner's write permission.
// The SQL credential is still shared by this local fixture, not an auth fence.
var (
	errOwnership = errors.New("stale owner or unresolved statement")
	errUnknown   = errors.New("submission outcome unknown; no automatic replay")
)

type journal struct {
	db     *sql.DB
	domain string
}

type journalStep struct {
	SQL, Hash, State, QueryID string
	Epoch, Snapshot           int64
}

func newJournal(ctx context.Context, db *sql.DB, domain string) (*journal, error) {
	return createJournal(ctx, db, domain, false)
}

func createJournal(ctx context.Context, db *sql.DB, domain string, reopen bool) (*journal, error) {
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS qualification.recovery_domains (
 domain TEXT PRIMARY KEY, epoch BIGINT NOT NULL CHECK(epoch>0), busy TEXT);
 CREATE TABLE IF NOT EXISTS qualification.recovery_steps (
 domain TEXT NOT NULL REFERENCES qualification.recovery_domains(domain), step TEXT NOT NULL,
 sql_text TEXT NOT NULL, sql_hash TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('prepared','submitting','confirmed')),
 owner_epoch BIGINT NOT NULL DEFAULT 0, query_id TEXT, snapshot BIGINT,
 PRIMARY KEY(domain,step), CHECK(snapshot IS NULL OR snapshot>0));`)
	if err != nil {
		return nil, err
	}
	insert := `INSERT INTO qualification.recovery_domains VALUES ($1,1,NULL)`
	if reopen {
		insert += ` ON CONFLICT DO NOTHING`
	}
	_, err = db.ExecContext(ctx, insert, domain)
	return &journal{db, domain}, err
}

func (j *journal) prepare(ctx context.Context, name, statement string) error {
	statement = taggedStatement(j.domain, name, statement)
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(statement)))
	_, err := j.db.ExecContext(ctx, `INSERT INTO qualification.recovery_steps(domain,step,sql_text,sql_hash,state) VALUES ($1,$2,$3,$4,'prepared') ON CONFLICT DO NOTHING`, j.domain, name, statement, hash)
	if err != nil {
		return err
	}
	s, err := j.load(ctx, name)
	if err == nil && (s.SQL != statement || s.Hash != hash) {
		return errors.New("immutable prepared step differs")
	}
	return err
}

// Binding the entire statement and domain/step identity avoids recovering a
// different job that happens to issue the same DML. No matching by time/latest.
func taggedStatement(domain, name, statement string) string {
	identity, _ := json.Marshal([]string{domain, name, statement})
	return fmt.Sprintf("/* jsonstorage-attempt:%x */\n%s", sha256.Sum256(identity), statement)
}

func (j *journal) load(ctx context.Context, name string) (s journalStep, err error) {
	err = j.db.QueryRowContext(ctx, `SELECT sql_text,sql_hash,state,owner_epoch,coalesce(query_id,''),coalesce(snapshot,0) FROM qualification.recovery_steps WHERE domain=$1 AND step=$2`, j.domain, name).Scan(&s.SQL, &s.Hash, &s.State, &s.Epoch, &s.QueryID, &s.Snapshot)
	return
}

func (j *journal) lock(ctx context.Context, tx *sql.Tx, epoch int64, busy string) error {
	var actual int64
	var active string
	if err := tx.QueryRowContext(ctx, `SELECT epoch,coalesce(busy,'') FROM qualification.recovery_domains WHERE domain=$1 FOR UPDATE`, j.domain).Scan(&actual, &active); err != nil {
		return err
	}
	if actual != epoch || active != busy {
		return errOwnership
	}
	return nil
}

func (j *journal) reserve(ctx context.Context, name string, epoch int64) (string, error) {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx, epoch, ""); err != nil {
		return "", err
	}
	var statement string
	err = tx.QueryRowContext(ctx, `UPDATE qualification.recovery_steps SET state='submitting',owner_epoch=$3 WHERE domain=$1 AND step=$2 AND state='prepared' RETURNING sql_text`, j.domain, name, epoch).Scan(&statement)
	if err != nil {
		return "", errUnknown
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.recovery_domains SET busy=$2 WHERE domain=$1`, j.domain, name); err != nil {
		return "", err
	}
	return statement, tx.Commit()
}

func (j *journal) observe(ctx context.Context, name string, epoch int64, id string) error {
	if id == "" {
		return errUnknown
	}
	res, err := j.db.ExecContext(ctx, `UPDATE qualification.recovery_steps s SET query_id=$4 FROM qualification.recovery_domains d WHERE s.domain=$1 AND s.step=$2 AND s.owner_epoch=$3 AND s.state='submitting' AND (s.query_id IS NULL OR s.query_id=$4) AND d.domain=s.domain AND d.epoch=$3 AND d.busy=s.step`, j.domain, name, epoch, id)
	return exactlyOne(res, err)
}

func exactlyOne(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errOwnership
	}
	return nil
}

// Only called after an exact query->snapshot lookup AND a successful terminal
// coordinator check. Confirming a snapshot alone must never unlock the domain.
func (j *journal) confirm(ctx context.Context, name string, epoch int64, id string, snapshot int64) error {
	return j.recordConfirmed(ctx, name, epoch, id, snapshot)
}

// recordConfirmed is shared persistence only. Callers must establish their
// evidence first: terminal-query attribution OR the restricted receipt compiler
// plus exact parent lineage, atomic receipt and expected changed-row contents.
func (j *journal) recordConfirmed(ctx context.Context, name string, epoch int64, id string, snapshot int64) error {
	if snapshot <= 0 || id == "" {
		return errUnknown
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = j.lock(ctx, tx, epoch, name); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.recovery_steps SET state='confirmed',snapshot=$5 WHERE domain=$1 AND step=$2 AND owner_epoch=$3 AND query_id=$4 AND state='submitting'`, j.domain, name, epoch, id, snapshot)
	if err = exactlyOne(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.recovery_domains SET busy=NULL WHERE domain=$1`, j.domain); err != nil {
		return err
	}
	return tx.Commit()
}

func (j *journal) advance(ctx context.Context, epoch int64) error {
	res, err := j.db.ExecContext(ctx, `UPDATE qualification.recovery_domains SET epoch=epoch+1 WHERE domain=$1 AND epoch=$2 AND busy IS NULL`, j.domain, epoch)
	return exactlyOne(res, err)
}

// guard executes inside the SAME transaction that advances the published view.
// It is a cooperative publisher fence, not an Iceberg credential-level fence.
func (j *journal) guard(ctx context.Context, tx *sql.Tx, epoch int64, vector map[string]int64) error {
	if err := j.lock(ctx, tx, epoch, ""); err != nil {
		return err
	}
	for name, snapshot := range vector {
		var actual int64
		if err := tx.QueryRowContext(ctx, `SELECT snapshot FROM qualification.recovery_steps WHERE domain=$1 AND step=$2 AND state='confirmed'`, j.domain, name).Scan(&actual); err != nil {
			return err
		}
		if actual != snapshot {
			return errors.New("published vector differs from confirmed job outputs")
		}
	}
	return nil
}

func (p *probe) recoverStep(j *journal, name string) (int64, error) {
	s, err := j.load(p.ctx, name)
	if err != nil {
		return 0, err
	}
	if s.State == "confirmed" {
		return s.Snapshot, nil
	}
	if s.State != "submitting" {
		return 0, errUnknown
	}
	if s.QueryID == "" {
		if err = j.discover(p.ctx, p.client, name, s); err != nil {
			return 0, errors.Join(errUnknown, err)
		}
		s, err = j.load(p.ctx, name)
		if err != nil {
			return 0, err
		}
	}
	if err = p.client.Finished(p.ctx, s.QueryID); err != nil {
		return 0, errors.Join(errUnknown, err)
	}
	snapshot, err := p.snapshot(name, s.QueryID)
	if err != nil {
		return 0, err
	}
	return snapshot, j.confirm(p.ctx, name, s.Epoch, s.QueryID, snapshot)
}

func (p *probe) journalWrite(j *journal, name string, epoch int64) (int64, error) {
	statement, err := j.reserve(p.ctx, name, epoch)
	if err != nil {
		return 0, err
	}
	r, err := p.client.QueryObserved(p.ctx, statement, func(id string) error { return j.observe(p.ctx, name, epoch, id) })
	p.report.Checks = append(p.report.Checks, Check{"journal_write_" + name, r.ID, r.ElapsedMS, r.Stats})
	if err != nil {
		return 0, err
	}
	return p.recoverStep(j, name)
}
