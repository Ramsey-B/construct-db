package lakerecords

import (
	"errors"
	"testing"
	"time"
)

func retirementCategory(t *testing.T, r CountRuntimeRetirementReport, name string) CountRuntimeRetirementCategory {
	t.Helper()
	for _, c := range r.Categories {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("missing category %s", name)
	return CountRuntimeRetirementCategory{}
}

func TestCountRuntimeRetirementControl(t *testing.T) {
	t.Run("clean namespace and durable namespace-scoped fence", func(t *testing.T) {
		ctx, a, _ := countRetirementFixture(t)
		r, err := a.LegacyCountRetirementReport(ctx, 8)
		if err != nil || r.HasBlockers || r.EnrollmentClosed {
			t.Fatalf("clean: %+v %v", r, err)
		}
		if err = a.CloseLegacyCountEnrollment(ctx); err != nil {
			t.Fatal(err)
		}
		// Reinitialization must not clear a durable fence or depend on Go memory.
		if err = a.Init(ctx); err != nil {
			t.Fatal(err)
		}
		// Exercise the definition-cache miss on an existing populated database,
		// not just Init's cached path. Reapplying DDL must preserve the fence.
		if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.definitions SET digest=$1 WHERE name='admission'`, hashString("prior-retirement-definition")); err != nil {
			t.Fatal(err)
		}
		if err = a.Init(ctx); err != nil {
			t.Fatal(err)
		}
		var digest string
		if err = a.control.QueryRowContext(ctx, `SELECT digest FROM lake_admission.definitions WHERE name='admission'`).Scan(&digest); err != nil || digest != admissionDefinitionDigest() {
			t.Fatalf("definition cache was not advanced: %q %v", digest, err)
		}
		fresh := &Admission{control: a.control, store: a.store, namespace: a.namespace}
		if err = fresh.CloseLegacyCountEnrollment(ctx); err != nil {
			t.Fatal(err)
		}
		r, err = fresh.LegacyCountRetirementReport(ctx, 8)
		if err != nil || r.HasBlockers || !r.EnrollmentClosed {
			t.Fatalf("closed: %+v %v", r, err)
		}
		other := &Admission{control: a.control, store: a.store, namespace: a.namespace + "_other"}
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = a.checkLegacyCountEnrollment(ctx, tx); !errors.Is(err, ErrConflict) {
			t.Fatalf("closed namespace reopened: %v", err)
		}
		if err = other.checkLegacyCountEnrollment(ctx, tx); err != nil {
			t.Fatalf("unrelated namespace blocked: %v", err)
		}
	})
	t.Run("expired attempts retain durable holds and bounded report", func(t *testing.T) {
		ctx, a, _ := countRetirementFixture(t)
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_task_builds(namespace,id,state,pin_token) VALUES($1,'held-build','running','durable-pin')`, a.namespace); err != nil {
			t.Fatal(err)
		}
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_tasks(namespace,build,id,state,owner,lease_until) SELECT $1,'held-build',i::text,'leased','dead-worker',clock_timestamp()-interval '1 hour' FROM generate_series(1,3) i`, a.namespace); err != nil {
			t.Fatal(err)
		}
		if err := a.CloseLegacyCountEnrollment(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := a.LegacyCountRetirementReport(ctx, 1)
		if err != nil || !r.HasBlockers || !r.EnrollmentClosed {
			t.Fatalf("lost holds: %+v %v", r, err)
		}
		if c := retirementCategory(t, r, "source_holds"); c.Observed != 1 || !c.BlocksRemoval {
			t.Fatalf("hold: %+v", c)
		}
		if final, e := a.FinalizeLegacyCountRetirement(ctx, 1); !errors.Is(e, ErrConflict) || final.Retired || !final.HasBlockers {
			t.Fatalf("expired lease permitted final retirement: %+v %v", final, e)
		}
		if c := retirementCategory(t, r, "unresolved_map_attempts"); c.Observed != 2 || !c.More || len(c.IdentityHashes) != 1 {
			t.Fatalf("bounded: %+v", c)
		}
		var held bool
		if err = a.control.QueryRowContext(ctx, `SELECT pin_token IS NOT NULL FROM lake_admission.count_summary_task_builds WHERE namespace=$1 AND id='held-build'`, a.namespace).Scan(&held); err != nil || !held {
			t.Fatalf("report changed source protection: %v %v", held, err)
		}
	})
	t.Run("close waits for admitted transaction", func(t *testing.T) {
		ctx, a, _ := countRetirementFixture(t)
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = a.checkLegacyCountEnrollment(ctx, tx); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- a.CloseLegacyCountEnrollment(ctx) }()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var waiting bool
			err = a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND mode='ExclusiveLock' AND NOT granted AND classid=((hashtextextended($1,0)>>32)&4294967295)::oid AND objid=(hashtextextended($1,0)&4294967295)::oid)`, "count-runtime-enrollment/"+a.namespace).Scan(&waiting)
			if err != nil {
				t.Fatal(err)
			}
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("fence did not wait on enrollment lock")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		tx, err = a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = a.checkLegacyCountEnrollment(ctx, tx); !errors.Is(err, ErrConflict) {
			t.Fatalf("post-fence enrollment: %v", err)
		}
	})
}
