package schemapg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
)

func TestBackgroundRelatedClaimsPostgres(t *testing.T) {
	if os.Getenv("SCHEMA_TEST_POSTGRES_DSN") == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", os.Getenv("SCHEMA_TEST_POSTGRES_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ns := fmt.Sprintf("related-claims-%d", time.Now().UnixNano())
	r, _ := New(db, ns)
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, table := range []string{"background_jobs", "background_group_turns", "background_kind_service"} {
			_, e := db.ExecContext(context.Background(), "DELETE FROM json_schema."+table+" WHERE namespace=$1", ns)
			if e != nil {
				t.Error(e)
			}
		}
	}()
	for _, group := range []string{"a", "b"} {
		for i := 0; i < 10; i++ {
			s := backgroundwork.JobSpec{Tenant: "t", Kind: "validate", HandlerVersion: 1, Target: fmt.Sprintf("%s-%d", group, i), SchedulingGroup: group, PolicyRevision: "v1", Inputs: []backgroundwork.Revision{{Name: "source", Value: "v1"}}, Required: backgroundwork.Budget{WallTime: time.Second}}
			if _, err = r.Enqueue(ctx, s, 0, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
	}
	first, found, err := r.Claim(ctx, time.Minute)
	if err != nil || !found || first.Spec.Target != "a-0" {
		t.Fatal(first, found, err)
	}
	stale := first
	stale.LeaseToken = "wrong"
	if _, err = r.ClaimRelated(ctx, stale, time.Minute, 7); !errors.Is(err, backgroundwork.ErrStaleClaim) {
		t.Fatal("stale first lease accepted", err)
	}
	if _, err = r.ClaimRelated(ctx, first, time.Minute, 8); !errors.Is(err, backgroundwork.ErrInvalidClaim) {
		t.Fatal("unbounded batch", err)
	}
	guard, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Rollback()
	if _, err = guard.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text,$2::text)::text,0))`, ns, "t"); err != nil {
		t.Fatal(err)
	}
	if blocked, e := r.ClaimRelated(ctx, first, time.Minute, 7); e != nil || len(blocked) != 0 {
		t.Fatal("tenant admission lock bypassed", blocked, e)
	}
	if err = guard.Rollback(); err != nil {
		t.Fatal(err)
	}
	more, err := r.ClaimRelated(ctx, first, time.Minute, 7)
	if err != nil || len(more) != 7 {
		t.Fatal(more, err)
	}
	seen := map[string]bool{first.LeaseToken: true}
	for i, c := range more {
		if c.Spec.Target != fmt.Sprintf("a-%d", i+1) || seen[c.LeaseToken] {
			t.Fatal("priority/order/token lost", c)
		}
		seen[c.LeaseToken] = true
	}
	parallel, found, err := r.Claim(ctx, time.Minute)
	if err != nil || !found || parallel.Spec.SchedulingGroup != "b" {
		t.Fatal("independent group did not run beside batch", parallel, found, err)
	}
	if twice, e := r.ClaimRelated(ctx, first, time.Minute, 7); e != nil || len(twice) != 0 {
		t.Fatal("batch expanded twice", twice, e)
	}
	// Supersession fences only the affected member, not the rest of its batch.
	newSpec := more[0].Spec
	newSpec.Inputs = []backgroundwork.Revision{{Name: "source", Value: "v2"}}
	if _, err = r.Enqueue(ctx, newSpec, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err = r.Complete(ctx, more[0], backgroundwork.Complete("stale"), backgroundwork.Usage{}); !errors.Is(err, backgroundwork.ErrStaleClaim) {
		t.Fatal("superseded member completed", err)
	}
	for _, c := range append([]backgroundwork.Claim{first}, more[1:]...) {
		if err = r.Complete(ctx, c, backgroundwork.Complete("done"), backgroundwork.Usage{WallTime: time.Millisecond}); err != nil {
			t.Fatal(err)
		}
	}
	if err = r.Complete(ctx, parallel, backgroundwork.Complete("done"), backgroundwork.Usage{WallTime: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	next, found, err := r.Claim(ctx, time.Minute)
	if err != nil || !found {
		t.Fatal("batch monopolized group turns", next, found, err)
	}
	if err = r.Release(ctx, next, backgroundwork.Release{}); err != nil {
		t.Fatal(err)
	}
}
