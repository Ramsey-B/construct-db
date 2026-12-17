package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
)

func TestBackgroundClaimComputesTenantHeadsOncePostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	ns := fmt.Sprintf("claim-plan-%d", time.Now().UnixNano())
	r, err := New(db, ns)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := db.ExecContext(cleanup, `DELETE FROM json_schema.background_jobs WHERE namespace=$1`, ns); err != nil {
			t.Error(err)
		}
		if _, err := db.ExecContext(cleanup, `DELETE FROM json_schema.background_group_turns WHERE namespace=$1`, ns); err != nil {
			t.Error(err)
		}
		if _, err := db.ExecContext(cleanup, `DELETE FROM json_schema.background_kind_service WHERE namespace=$1`, ns); err != nil {
			t.Error(err)
		}
	}()
	var promotedJobID string
	for i := 0; i < 256; i++ {
		spec := backgroundwork.JobSpec{Tenant: "t", Kind: "test", HandlerVersion: 1, Target: fmt.Sprintf("col-%03d", i), PolicyRevision: "v1", Inputs: []backgroundwork.Revision{{Name: "source", Value: "v1"}}, Required: backgroundwork.Budget{WallTime: time.Second, MetadataReads: 1}}
		if _, err = r.Enqueue(ctx, spec, 0, time.Now()); err != nil {
			t.Fatal(err)
		}
		if i == 255 {
			spec.SchedulingGroup = "promoted"
			out, e := r.Enqueue(ctx, spec, 1, time.Now())
			if e != nil || out.Created {
				t.Fatal("priority upgrade duplicated work", out, e)
			}
			promotedJobID = out.JobID
		}
	}
	var promotedPriority int
	var promotedGroup, promotedSpecGroup string
	if err = db.QueryRowContext(ctx, `SELECT priority,scheduling_group,spec->>'SchedulingGroup'
FROM json_schema.background_jobs WHERE namespace=$1 AND tenant='t' AND job_id=$2`, ns, promotedJobID).Scan(&promotedPriority, &promotedGroup, &promotedSpecGroup); err != nil || promotedPriority != 1 || promotedGroup != "promoted" || promotedSpecGroup != "promoted" {
		t.Fatal("priority upgrade did not move the job and serialized spec together", promotedPriority, promotedGroup, promotedSpecGroup, err)
	}
	// EXPLAIN ANALYZE executes only this test namespace's claim in a rolled-back
	// transaction. Assert plan work, not a machine-dependent latency threshold.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var raw []byte
	if err = tx.QueryRowContext(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+backgroundClaimSQL, ns, "diagnostic-token", int64(60000)).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var plan any
	if err = json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	found := false
	activeFound := false
	var visit func(any)
	visit = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			if x["Subplan Name"] == "CTE active_groups" {
				activeFound = true
				if x["Actual Loops"] != float64(1) {
					t.Error("active groups recomputed", x)
				}
			}
			if x["Subplan Name"] == "CTE tenant_heads" {
				found = true
				if x["Actual Loops"] != float64(1) {
					t.Error("tenant heads recomputed", x)
				}
			}
			for _, child := range x {
				visit(child)
			}
		case []any:
			for _, child := range x {
				visit(child)
			}
		}
	}
	visit(plan)
	if !found || !activeFound {
		t.Fatalf("missing materialized tenant heads: %s", raw)
	}
	claim, found, err := r.Claim(ctx, time.Minute)
	if err != nil || !found || claim.Spec.Target != "col-000" {
		t.Fatal("oldest default-group work changed", claim, found, err)
	}
	defaultClaim := claim
	claim, found, err = r.Claim(ctx, time.Minute)
	if err != nil || !found || claim.Spec.Target != "col-255" || claim.Spec.SchedulingGroup != "promoted" {
		t.Fatal("promoted independent group was not claimable", claim, found, err)
	}
	var createdBefore time.Time
	if err = db.QueryRowContext(ctx, `SELECT created_at FROM json_schema.background_jobs WHERE namespace=$1 AND tenant=$2 AND job_id=$3`, ns, claim.Spec.Tenant, claim.JobID).Scan(&createdBefore); err != nil {
		t.Fatal(err)
	}
	if _, found, err = r.Claim(ctx, time.Minute); err != nil || found {
		t.Fatal("active scheduling-group leases were bypassed", found, err)
	}
	if err = r.Complete(ctx, claim, backgroundwork.Complete("done"), backgroundwork.Usage{}); err != nil {
		t.Fatal(err)
	}
	var createdAfter, updatedAfter time.Time
	if err = db.QueryRowContext(ctx, `SELECT created_at,updated_at FROM json_schema.background_jobs WHERE namespace=$1 AND tenant=$2 AND job_id=$3`, ns, claim.Spec.Tenant, claim.JobID).Scan(&createdAfter, &updatedAfter); err != nil || !createdAfter.Equal(createdBefore) || updatedAfter.Before(createdAfter) {
		t.Fatal("job creation timestamp changed across claim/completion", createdBefore, createdAfter, updatedAfter, err)
	}
	if _, found, err = r.Claim(ctx, time.Minute); err != nil || found {
		t.Fatal("default scheduling-group lease was bypassed after promoted completion", found, err)
	}
	if err = r.Complete(ctx, defaultClaim, backgroundwork.Complete("done"), backgroundwork.Usage{}); err != nil {
		t.Fatal(err)
	}
	claim, found, err = r.Claim(ctx, time.Minute)
	if err != nil || !found || claim.Spec.Target != "col-001" {
		t.Fatal("oldest ready work changed", claim, found, err)
	}
	t.Log("256-job namespace: active groups and tenant heads computed once; priority promotion, independent groups, same-group leases and oldest-ready ordering preserved")
}
