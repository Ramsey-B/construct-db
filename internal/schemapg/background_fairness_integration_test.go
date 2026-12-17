package schemapg

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
)

func TestBackgroundStageAndGroupFairnessPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ns := fmt.Sprintf("fair-work-%d", time.Now().UnixNano())
	r, err := New(db, ns)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, table := range []string{"background_jobs", "background_group_turns", "background_kind_service"} {
			if _, e := db.ExecContext(clean, `DELETE FROM json_schema.`+table+` WHERE namespace=$1`, ns); e != nil {
				t.Error(e)
			}
		}
	}()
	enqueue := func(kind, group, target string, priority int) {
		spec := backgroundwork.JobSpec{Tenant: "t", Kind: kind, SchedulingGroup: group, HandlerVersion: 1, Target: target, PolicyRevision: "v1", Inputs: []backgroundwork.Revision{{Name: "revision", Value: "v1"}}, Required: backgroundwork.Budget{WallTime: time.Second}}
		if _, e := r.Enqueue(ctx, spec, priority, time.Now()); e != nil {
			t.Fatal(e)
		}
	}
	// Each stage has a busy collection and two quieter collections. New high
	// priority jobs AND new groups arrive every turn; neither may starve old work.
	for _, kind := range []string{"nominate", "validate", "enrich"} {
		for _, group := range []string{"busy", "quiet-a", "quiet-b"} {
			for i := 0; i < 3; i++ {
				enqueue(kind, group, fmt.Sprintf("%s/%s/%d", kind, group, i), 0)
			}
		}
	}
	seen := map[string]int{}
	for i := 0; i < 9; i++ {
		enqueue("validate", "busy", fmt.Sprintf("urgent-%d", i), 1024)
		enqueue("validate", fmt.Sprintf("new-%d", i), fmt.Sprintf("new-%d", i), 1024)
		// Repository recreation must not reset persisted turns.
		r, _ = New(db, ns)
		c, found, e := r.Claim(ctx, time.Minute)
		if e != nil || !found {
			t.Fatal(c, found, e)
		}
		seen[c.Spec.Kind+"/"+c.Spec.SchedulingGroup]++
		if e = r.Complete(ctx, c, backgroundwork.Complete("done"), backgroundwork.Usage{}); e != nil {
			t.Fatal(e)
		}
	}
	for _, kind := range []string{"nominate", "validate", "enrich"} {
		for _, group := range []string{"busy", "quiet-a", "quiet-b"} {
			if seen[kind+"/"+group] != 1 {
				t.Fatalf("stage/group starved or monopolized: %v", seen)
			}
		}
	}
	var floor, joined time.Time
	if e := db.QueryRowContext(ctx, `SELECT min(g.last_claimed) FROM json_schema.background_group_turns g
WHERE g.namespace=$1 AND g.tenant='t' AND g.kind='validate'
AND EXISTS(SELECT 1 FROM json_schema.background_jobs j WHERE j.namespace=g.namespace AND j.tenant=g.tenant
AND j.kind=g.kind AND j.scheduling_group=g.scheduling_group AND j.state IN ('pending','retry','checkpoint','leased') AND j.not_before<=now())`, ns).Scan(&floor); e != nil {
		t.Fatal(e)
	}
	enqueue("validate", "late-collection", "late-job", 0)
	if e := db.QueryRowContext(ctx, `SELECT last_claimed FROM json_schema.background_group_turns
WHERE namespace=$1 AND tenant='t' AND kind='validate' AND scheduling_group='late-collection'`, ns).Scan(&joined); e != nil || !joined.Equal(floor) {
		t.Fatal("late collection joined at arrival time instead of active service floor", joined, floor, e)
	}
	// Independent groups for one tenant can consume added capacity while each
	// group remains serial. Keep these leases live for the cross-tenant check.
	leasedGroups := map[string]bool{}
	for i := 0; i < 4; i++ {
		c, found, e := r.Claim(ctx, time.Minute)
		if e != nil || !found || c.Spec.Tenant != "t" {
			t.Fatal(c, found, e)
		}
		key := c.Spec.Kind + "/" + c.Spec.SchedulingGroup
		if leasedGroups[key] {
			t.Fatal("same scheduling group admitted concurrently", key)
		}
		leasedGroups[key] = true
	}
	// The first tenant remains leased. A different tenant must make progress;
	// Ten-times-costlier steps with four shares should receive four turns per
	// ten cheap turns, not equal job counts or unbounded priority.
	for _, kind := range []string{"cheap", "expensive"} {
		for i := 0; i < 24; i++ {
			spec := backgroundwork.JobSpec{Tenant: "cost", Kind: kind, HandlerVersion: 1, Target: fmt.Sprintf("%s-%d", kind, i), PolicyRevision: "v1", Inputs: []backgroundwork.Revision{{Name: "r", Value: "v1"}}}
			if kind == "expensive" {
				spec.ServiceWeight = 4
			}
			if _, e := r.Enqueue(ctx, spec, 0, time.Now()); e != nil {
				t.Fatal(e)
			}
		}
	}
	cost := map[string]time.Duration{}
	counts := map[string]int{}
	for i := 0; i < 14; i++ {
		c, found, e := r.Claim(ctx, time.Minute)
		if e != nil || !found || c.Spec.Tenant != "cost" {
			t.Fatal(c, found, e)
		}
		charge := time.Millisecond
		if c.Spec.Kind == "expensive" {
			charge = 10 * time.Millisecond
		}
		cost[c.Spec.Kind] += charge
		counts[c.Spec.Kind]++
		if e = r.Complete(ctx, c, backgroundwork.Complete("done"), backgroundwork.Usage{WallTime: charge}); e != nil {
			t.Fatal(e)
		}
	}
	if counts["cheap"] != 10 || counts["expensive"] != 4 || cost["cheap"]*4 != cost["expensive"] {
		t.Fatal("stage allocation ignored measured cost", counts, cost)
	}
	t.Log("all 3 stages x 3 original groups served in 9 turns despite high-priority/new-group arrivals; four independent same-tenant groups and cross-tenant progress pass")
}
