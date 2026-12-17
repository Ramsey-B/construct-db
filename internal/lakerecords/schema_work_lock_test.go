package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Hold the same parent-row lock as publication, let the real schema operation
// reach its blocking lock, then publish a notification. No timing-only race or
// shortened production lease. Before the fix these two operations deadlock.
func TestSchemaRefreshPublicationLockOrder(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, mode := range []string{"finish-unopened", "finish", "resume", "abandon"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("refresh-lock-%s-%d", mode, time.Now().UnixNano())}
			c := jsonprofile.Collection{TenantID: "test", CollectionID: "records"}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
				t.Fatal(err)
			}
			r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
				return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/one.metadata.json"}, nil
			}, QueryReaderOptions{ProtectCuts: true})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			s, _ := NewSchemaSource(r)
			if _, err = s.AdoptRefresh(ctx, "", 16); err != nil {
				t.Fatal(err)
			}
			w, found, err := s.ClaimRefresh(ctx, false)
			if err != nil || !found {
				t.Fatal(found, err)
			}
			if mode != "finish-unopened" {
				snap, err := s.OpenRefresh(ctx, w)
				if err != nil {
					t.Fatal(err)
				}
				if err = snap.Close(); err != nil {
					t.Fatal(err)
				}
			}
			publication, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer publication.Rollback()
			var pid int
			if err = publication.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(c)).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				switch mode {
				case "finish-unopened":
					done <- s.FinishRefresh(ctx, w, false, 0)
				case "finish":
					done <- s.FinishRefresh(ctx, w, true, 0)
				case "abandon":
					done <- s.AbandonRefresh(ctx, w)
				case "resume":
					snap, e := s.OpenRefresh(ctx, w)
					if e == nil {
						e = snap.Close()
					}
					done <- e
				}
			}()
			for {
				var waiting bool
				if err = db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("operation did not wait on publisher: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(5 * time.Millisecond):
				}
			}
			if err = a.requestSchemaRefresh(ctx, publication, scopeKey(c)); err != nil {
				t.Fatal("publication notification blocked by schema lock inversion", err)
			}
			if err = publication.Commit(); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err != nil {
				t.Fatal("schema operation failed after publication", err)
			}
			var requested, completed int64
			if err = db.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.schema_work WHERE namespace=$1`, a.namespace).Scan(&requested, &completed); err != nil {
				t.Fatal(err)
			}
			want := int64(0)
			if mode == "finish" {
				want = w.Version
			}
			if requested != w.Version+1 || completed != want {
				t.Fatal("new work lost or acknowledged", requested, completed)
			}
			if mode == "resume" {
				if err = s.AbandonRefresh(ctx, w); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Adoption used to insert the child work row before obtaining the collection
// parent lock. A publisher holding the parent and requesting that same child then
// formed a real cycle. Prove adoption waits before insertion, so publication can
// durably signal work and the adopter can subsequently observe it.
func TestSchemaRefreshAdoptionPublicationLockOrder(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("refresh-adopt-lock-%d", time.Now().UnixNano())}
	s := &SchemaSource{reader: &QueryReader{admission: a}}
	c := jsonprofile.Collection{TenantID: "test", CollectionID: "records"}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	publication, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer publication.Rollback()
	var pid int
	if err = publication.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(c)).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, e := s.AdoptRefresh(ctx, "", 16)
		done <- e
	}()
	for {
		var waiting bool
		if err = db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err = <-done:
			t.Fatalf("adoption did not lock the parent before insertion: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err = a.requestSchemaRefresh(ctx, publication, scopeKey(c)); err != nil {
		t.Fatal("publication notification blocked by adoption lock inversion", err)
	}
	if err = publication.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	var count int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_work WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&count); err != nil || count != 1 {
		t.Fatal("publication/adoption lost or duplicated work", count, err)
	}
}

func TestSchemaRefreshClaimsSkipPublishingCollection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, audit := range []bool{false, true} {
		t.Run(fmt.Sprint("audit=", audit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			a := &Admission{control: db, namespace: fmt.Sprintf("refresh-claim-%d", time.Now().UnixNano())}
			s := &SchemaSource{reader: &QueryReader{admission: a}}
			busy := jsonprofile.Collection{TenantID: "test", CollectionID: "busy"}
			other := jsonprofile.Collection{TenantID: "test", CollectionID: "other"}
			for _, c := range []jsonprofile.Collection{busy, other} {
				if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = s.AdoptRefresh(ctx, "", 16); err != nil {
				t.Fatal(err)
			}
			if audit {
				if _, err = db.ExecContext(ctx, `UPDATE lake_admission.schema_work SET completed=requested WHERE namespace=$1`, a.namespace); err != nil {
					t.Fatal(err)
				}
			}
			publication, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer publication.Rollback()
			if _, err = publication.ExecContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(busy)); err != nil {
				t.Fatal(err)
			}
			short, stop := context.WithTimeout(ctx, 2*time.Second)
			w, found, err := s.ClaimRefresh(short, audit)
			stop()
			if err != nil || !found || w.Collection != other {
				t.Fatal("publisher blocked unrelated claim", w, found, err)
			}
			short, stop = context.WithTimeout(ctx, 2*time.Second)
			_, found, err = s.ClaimRefresh(short, audit)
			stop()
			if err != nil || found {
				t.Fatal("busy or active collection claimed", found, err)
			}
			if err = a.requestSchemaRefresh(ctx, publication, scopeKey(busy)); err != nil {
				t.Fatal(err)
			}
			if err = publication.Commit(); err != nil {
				t.Fatal(err)
			}
			// All claimers target one now-eligible collection. Exactly one may win.
			start := make(chan struct{})
			results := make(chan error, 8)
			wins := make(chan bool, 8)
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					w, found, e := s.ClaimRefresh(ctx, audit)
					if e == nil && found && (w.Collection != busy || w.Version != 2) {
						e = fmt.Errorf("wrong claimed version: %+v", w)
					}
					results <- e
					wins <- found
				}()
			}
			close(start)
			wg.Wait()
			close(results)
			close(wins)
			for e := range results {
				if e != nil {
					t.Fatal(e)
				}
			}
			n := 0
			for won := range wins {
				if won {
					n++
				}
			}
			if n != 1 {
				t.Fatal("duplicate/lost claims", n)
			}
		})
	}
}
