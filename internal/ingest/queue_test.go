package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestQueueLeasesOneRunAndRejectsAnExpiredCheckpoint(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable ingest control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("queue%d", time.Now().UnixNano())
	queue, err := NewQueue(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = queue.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.learned WHERE namespace=$1`,
			`DELETE FROM lake_ingest.budgets WHERE namespace=$1`,
			`DELETE FROM lake_ingest.pauses WHERE namespace=$1`,
			`DELETE FROM lake_ingest.fairness WHERE namespace=$1`,
			`DELETE FROM lake_ingest.queue WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.listings WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})
	for _, id := range []string{"aaa", "bbb"} {
		if err = queue.Put(ctx, Job{Tenant: "contoso", ConnectionID: id, Wait: time.Hour, Lease: time.Minute}); err != nil {
			t.Fatal(err)
		}
	}
	first, ok, err := queue.Claim(ctx)
	if err != nil || !ok || first.ConnectionID != "aaa" {
		t.Fatalf("first claim %+v %v %v", first, ok, err)
	}
	second, ok, err := queue.Claim(ctx)
	if err != nil || !ok || second.ConnectionID != "bbb" {
		t.Fatalf("second claim %+v %v %v", second, ok, err)
	}
	if _, ok, err = queue.Claim(ctx); err != nil || ok {
		t.Fatalf("third claim %v %v", ok, err)
	}

	progress, err := NewProgress(db, namespace, Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices"})
	if err != nil {
		t.Fatal(err)
	}
	leased := WithLease(ctx, first.LeaseID)
	if err = progress.Cursor().(listingBook).CommitListing(leased, "devices", `{"next":"1"}`, false, false, listingDelta{}); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_ingest.queue SET lease_expires=transaction_timestamp() - interval '1 second' WHERE namespace=$1 AND lease_id=$2`, namespace, first.LeaseID); err != nil {
		t.Fatal(err)
	}
	if err = progress.Cursor().(listingBook).CommitListing(leased, "devices", `{"next":"2"}`, false, false, listingDelta{}); !errors.Is(err, ErrLeaseExpired) {
		t.Fatal(err)
	}
	var state string
	if err = db.QueryRowContext(ctx, `SELECT state FROM lake_ingest.checkpoints WHERE namespace=$1`, namespace).Scan(&state); err != nil || state != `{"next":"1"}` {
		t.Fatalf("checkpoint %s err %v", state, err)
	}
	if err = queue.Finish(ctx, first.LeaseID); !errors.Is(err, ErrLeaseExpired) {
		t.Fatal(err)
	}
	again, ok, err := queue.Claim(ctx)
	if err != nil || !ok || again.ConnectionID != "aaa" {
		t.Fatalf("reclaim %+v %v %v", again, ok, err)
	}
	if err = queue.Finish(ctx, again.LeaseID); err != nil {
		t.Fatal(err)
	}
	var due bool
	if err = db.QueryRowContext(ctx, `SELECT next_due > transaction_timestamp() FROM lake_ingest.queue WHERE namespace=$1 AND connection_id='aaa'`, namespace).Scan(&due); err != nil || !due {
		t.Fatalf("due %v err %v", due, err)
	}
	if _, ok, err = queue.Claim(ctx); err != nil || ok {
		t.Fatalf("claim before the wait %v %v", ok, err)
	}
}

func TestClaimsRotateAcrossTenantsAndStayInsideTheBudget(t *testing.T) {
	db, namespace, queue := openQueue(t)
	for _, job := range []Job{
		{Tenant: "contoso", ConnectionID: "aaa", Wait: time.Hour, Lease: time.Minute},
		{Tenant: "contoso", ConnectionID: "aab", Wait: time.Hour, Lease: time.Minute},
		{Tenant: "fabrikam", ConnectionID: "mmm", Wait: time.Hour, Lease: time.Minute},
	} {
		if err := queue.Put(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	}
	first, ok, err := queue.Claim(context.Background())
	if err != nil || !ok || first.Tenant != "contoso" {
		t.Fatalf("first %+v %v %v", first, ok, err)
	}
	second, ok, err := queue.Claim(context.Background())
	if err != nil || !ok || second.Tenant != "fabrikam" {
		t.Fatalf("second %+v %v %v", second, ok, err)
	}
	_ = db
	_ = namespace

	tight, err := NewQueue(db, namespace+"b")
	if err != nil {
		t.Fatal(err)
	}
	if err = tight.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = tight.SetBudget(64 << 20); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM lake_ingest.fairness WHERE namespace=$1`, namespace+"b")
		_, _ = db.Exec(`DELETE FROM lake_ingest.queue WHERE namespace=$1`, namespace+"b")
	})
	if err = tight.Put(context.Background(), Job{Tenant: "contoso", ConnectionID: "small", Wait: time.Hour, Lease: time.Minute, Class: "small"}); err != nil {
		t.Fatal(err)
	}
	if err = tight.Put(context.Background(), Job{Tenant: "contoso", ConnectionID: "other", Wait: time.Hour, Lease: time.Minute, Class: "small"}); err != nil {
		t.Fatal(err)
	}
	if err = tight.Put(context.Background(), Job{Tenant: "fabrikam", ConnectionID: "wide", Wait: time.Hour, Lease: time.Minute, Class: "large"}); err != nil {
		t.Fatal(err)
	}
	held, ok, err := tight.Claim(context.Background())
	if err != nil || !ok || held.ConnectionID == "wide" {
		t.Fatalf("budget claim %+v %v %v", held, ok, err)
	}
	if _, ok, err = tight.Claim(context.Background()); err != nil || ok {
		t.Fatalf("over budget %v %v", ok, err)
	}
	if err = tight.Finish(context.Background(), held.LeaseID); err != nil {
		t.Fatal(err)
	}
	next, ok, err := tight.Claim(context.Background())
	if err != nil || !ok || next.ConnectionID == "wide" || next.ConnectionID == held.ConnectionID {
		t.Fatalf("after finish %+v %v %v", next, ok, err)
	}
}

func TestAPausedHostIsNotClaimed(t *testing.T) {
	db, namespace, queue := openQueue(t)
	directory, err := NewDirectory(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	paused := Connection{
		ID: "aaa", TenantID: "contoso", IntegrationID: "intune", CollectionID: "devices",
		BaseURL: "http://127.0.0.1:9", Path: "/v1", PageSize: 1, IDField: "id", AllowPrivate: true,
	}
	open := Connection{
		ID: "mmm", TenantID: "fabrikam", IntegrationID: "intune", CollectionID: "devices",
		BaseURL: "http://127.0.0.1:10", Path: "/v1", PageSize: 1, IDField: "id", AllowPrivate: true,
	}
	if err = directory.PutConnection(context.Background(), paused); err != nil {
		t.Fatal(err)
	}
	if err = directory.PutConnection(context.Background(), open); err != nil {
		t.Fatal(err)
	}
	for _, job := range []Job{
		{Tenant: paused.TenantID, ConnectionID: paused.ID, Wait: time.Hour, Lease: time.Minute},
		{Tenant: open.TenantID, ConnectionID: open.ID, Wait: time.Hour, Lease: time.Minute},
	} {
		if err = queue.Put(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	}
	pauses, err := NewPauses(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = pauses.Set(context.Background(), "127.0.0.1:9", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	first, ok, err := queue.Claim(context.Background())
	if err != nil || !ok || first.ConnectionID != "mmm" {
		t.Fatalf("paused host was claimed %+v %v %v", first, ok, err)
	}
	if _, ok, err = queue.Claim(context.Background()); err != nil || ok {
		t.Fatalf("second claim %v %v", ok, err)
	}
	if _, err = db.Exec(`UPDATE lake_ingest.pauses SET not_before=transaction_timestamp() - interval '1 second' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	next, ok, err := queue.Claim(context.Background())
	if err != nil || !ok || next.ConnectionID != "aaa" {
		t.Fatalf("after the pause %+v %v %v", next, ok, err)
	}
}

func openQueue(t *testing.T) (*sql.DB, string, *Queue) {
	t.Helper()
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable ingest control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("queuef%d", time.Now().UnixNano())
	queue, err := NewQueue(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = queue.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.learned WHERE namespace=$1`, namespace)
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.budgets WHERE namespace=$1`, namespace)
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.pauses WHERE namespace=$1`, namespace)
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.connections WHERE namespace=$1`, namespace)
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.fairness WHERE namespace=$1`, namespace)
		_, _ = db.ExecContext(clean, `DELETE FROM lake_ingest.queue WHERE namespace=$1`, namespace)
	})
	return db, namespace, queue
}
