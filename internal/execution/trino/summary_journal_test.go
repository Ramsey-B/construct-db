package trino

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// Controls for journal rows created without a qualified submission client.
func (j *SummaryJournal) begin(ctx context.Context, ordinal int, statement string) (summaryOperation, error) {
	return j.beginWithRegistration(ctx, ordinal, statement, false)
}

func journalFixture(t *testing.T) (context.Context, *sql.DB, string, SummaryInput, SummaryStage, string, string) {
	t.Helper()
	dsn := os.Getenv("TRINO_SUMMARY_TEST_CONTROL")
	if dsn == "" {
		t.Skip("disposable PostgreSQL journal fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS lake_admission;"+SummaryJournalDDL); err != nil {
		t.Fatal(err)
	}
	ns := fmt.Sprintf("trino_journal_%d", time.Now().UnixNano())
	in, stage := summaryFixture()
	in.Namespace = ns
	proof := strings.Repeat("a", 64)
	binding, err := SummaryBinding(in, stage, proof)
	if err != nil {
		t.Fatal(err)
	}
	id := sqlDigest(ns)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = EnrollSummaryJob(ctx, tx, ns, id, binding); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return ctx, db, id, in, stage, proof, binding
}

type journalBackend struct {
	calls, creates int
	lose           bool
	created        map[string]string
}

func (f *journalBackend) QueryObserved(_ context.Context, statement string, observe func(string) error) (Result, error) {
	f.calls++
	out := Result{ID: fmt.Sprint(f.calls), Stats: Stats{State: "FINISHED"}}
	if err := observe(out.ID); err != nil {
		return out, err
	}
	if strings.HasPrefix(statement, "CREATE TABLE ") {
		f.creates++
		parts := strings.Split(statement, " COMMENT '")
		if len(parts) != 2 {
			return out, errors.New("missing ownership marker")
		}
		name := strings.TrimPrefix(parts[0], "CREATE TABLE ")
		f.created[name] = strings.SplitN(parts[1], "'", 2)[0]
		if f.lose {
			f.lose = false
			return out, errors.New("committed but acknowledgment lost")
		}
	} else {
		n := "0"
		if strings.Contains(statement, "$snapshots") {
			n = "9007199254740993"
		}
		out.Rows = [][]json.RawMessage{{json.RawMessage(n)}}
	}
	return out, nil
}
func (f *journalBackend) recover(_ context.Context, table TableName, owner string) (Result, error) {
	name, _ := table.sql()
	if f.created[name] != owner {
		return Result{}, ErrSummaryUnknown
	}
	n := int64(2)
	return Result{UpdateCount: &n, Reconciled: true}, nil
}

func TestSummaryJournalLostReplyAndFencing(t *testing.T) {
	ctx, db, id, in, stage, proof, binding := journalFixture(t)
	first, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("double claim", err)
	}
	if err = first.Renew(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	backend := &journalBackend{lose: true, created: map[string]string{}}
	client, err := NewJournaledSummaryClient(backend, first, in, stage, proof, backend.recover)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = StageCountSummary(ctx, client, in, stage, func(string) error { return nil }); err == nil {
		t.Fatal("lost acknowledgment not surfaced")
	}
	called := false
	if err = first.WithCompleted(ctx, func(*sql.Tx, []Result) error { called = true; return nil }); !errors.Is(err, ErrSummaryFence) || called {
		t.Fatal("partial generation published", err)
	}
	var query string
	var completed bool
	if err = db.QueryRowContext(ctx, `SELECT query_id,result IS NOT NULL FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND ordinal=0`, in.Namespace, id).Scan(&query, &completed); err != nil || query != "1" || completed {
		t.Fatal(query, completed, err)
	}
	// Simulate lease expiry without a wall-clock wait, then construct a fresh
	// worker handle. The old handle must not record, submit, publish or release.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.trino_summary_jobs SET lease_until='-infinity' WHERE namespace=$1 AND id=$2`, in.Namespace, id); err != nil {
		t.Fatal(err)
	}
	second, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.observe(ctx, 0, "late"); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("stale observation", err)
	}
	if err = first.Release(ctx); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("stale release", err)
	}
	if err = first.Renew(ctx, time.Minute); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("stale renewal", err)
	}
	if _, err = StageCountSummary(ctx, client, in, stage, func(string) error { return nil }); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("stale execution", err)
	}
	client, err = NewJournaledSummaryClient(backend, second, in, stage, proof, backend.recover)
	if err != nil {
		t.Fatal(err)
	}
	out, err := StageCountSummary(ctx, client, in, stage, func(string) error { return nil })
	if err != nil || !out.Queries[0].Reconciled || backend.creates != 3 {
		t.Fatal(out, backend.creates, err)
	}
	calls := backend.calls
	if _, err = StageCountSummary(ctx, client, in, stage, func(string) error { return nil }); err != nil || backend.calls != calls {
		t.Fatal("replay resubmitted", err)
	}
	if err = second.WithCompleted(ctx, func(*sql.Tx, []Result) error { return nil }); err != nil {
		t.Fatal(err)
	}
	changed := in
	changed.Sources = append([]SummarySource(nil), in.Sources...)
	changed.Sources[0].Collection = "different"
	if _, err = NewJournaledSummaryClient(backend, second, changed, stage, proof, backend.recover); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("changed plan adopted old receipts", err)
	}
}

func TestSummaryJournalAbsentOutputNeverResubmits(t *testing.T) {
	ctx, db, id, in, stage, proof, binding := journalFixture(t)
	j, err := ClaimSummaryJob(ctx, db, in.Namespace, id, binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	statements, _ := summaryStatements(in, stage)
	// Crash between durable submission intent and HTTP POST: absence is not
	// sufficient to prove that a paused old process cannot still submit.
	if _, err = j.begin(ctx, 0, statements[0]); err != nil {
		t.Fatal(err)
	}
	backend := &journalBackend{created: map[string]string{}}
	c, err := NewJournaledSummaryClient(backend, j, in, stage, proof, backend.recover)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = StageCountSummary(ctx, c, in, stage, func(string) error { return nil }); !errors.Is(err, ErrSummaryUnknown) || backend.calls != 0 {
		t.Fatal("unknown write retried", err, backend.calls)
	}
	if _, err = j.begin(ctx, 1, statements[1]); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("skipped incomplete stage", err)
	}
	if _, err = j.begin(ctx, 0, statements[0]+" "); !errors.Is(err, ErrSummaryFence) {
		t.Fatal("changed intent accepted", err)
	}
}
