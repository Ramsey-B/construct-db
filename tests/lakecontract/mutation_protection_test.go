package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakeMutationProtection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MUTATION_PROTECTION") != "1" {
		t.Skip("explicit writer/retry retention qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, db, store, a, c := queueFixture(t)
	// The actual manifest maintenance executable requires the already-qualified
	// bucket layout. Provision a fresh table, never alter a retained failed one.
	c.CollectionID = "mutation-records"
	encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(encoded)
	engine, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	_, e = engine.ExecContext(ctx, `CREATE TABLE lake.generic.c_`+hex.EncodeToString(digest[:28])+` (
 tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,
 operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,
 profile_json BLOB,projection_complete BOOLEAN
 ) PARTITIONED BY (bucket(16,record_id)) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`)
	engine.Close()
	if e != nil {
		t.Fatal(e)
	}
	options := lakerecords.RetentionOptions{ProtectMutations: true}
	var generation int64
	reserve := func() (lakerecords.RetentionReservation, error) {
		return a.ReserveRetention(ctx, c, generation, options)
	}
	release := func(r lakerecords.RetentionReservation) {
		t.Helper()
		if err := a.ReleaseRetention(ctx, r); err != nil {
			t.Fatal(err)
		}
		generation = r.Generation
	}
	refuse := func() {
		t.Helper()
		if _, err := reserve(); !errors.Is(err, lakerecords.ErrBackpressure) {
			t.Fatal("unsafe reservation", err)
		}
	}
	ready := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
			t.Fatal(err)
		}
	}
	uses := func(want int) {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1`, warehouse).Scan(&n); err != nil || n != want {
			t.Fatal("mutation uses", n, want, err)
		}
	}
	step := func() {
		t.Helper()
		if worked, err := a.Step(ctx); err != nil || !worked {
			t.Fatal("publication", worked, err)
		}
	}
	config, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*config)}
	faultDB := sql.OpenDB(fault)
	defer faultDB.Close()
	faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	first := newQueueWrite(t, a, c, "one", ` {"value":9007199254740993} `)
	firstReceipt := publishQueue(t, a, first)[0]
	sameReceipt := func(a, b lakerecords.Receipt) bool {
		return a.Revision == b.Revision && a.Complete == b.Complete && a.PayloadRevision == b.PayloadRevision && a.Unchanged == b.Unchanged && a.ExpiresAt.Equal(b.ExpiresAt)
	}
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
	checkHeld := func() {
		t.Helper()
		result, e := reader.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
		if e != nil || len(result.Records) != 1 || result.Records[0].Raw != string(first.Raw) {
			t.Fatal("held raw", result, e)
		}
	}
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	spec := lakerecords.MaintenanceSpec{Version: 1, Kind: "bucket-manifests"}

	t.Run("atomic-pause-retries-and-lost-replies", func(t *testing.T) {
		fault.armed.Store(7)
		if _, e := faultA.ReserveRetention(ctx, c, 0, options); !errors.Is(e, errOwnerReply) {
			t.Fatal("reserve reply loss", e)
		}
		r, e := reserve()
		if e != nil || !r.ProtectMutations || len(r.Protected) != 1 {
			t.Fatal(r, e)
		}
		if _, e = a.ReserveRetention(ctx, c, 0); !errors.Is(e, lakerecords.ErrConflict) {
			t.Fatal("downgraded replay", e)
		}
		wrong := r
		wrong.ProtectMutations = false
		if e = a.ReleaseRetention(ctx, wrong); !errors.Is(e, lakerecords.ErrConflict) {
			t.Fatal("downgraded release", e)
		}
		// A missing write gate cannot be mistaken for an already-successful
		// release while the matching read scope is still reserved. No workers
		// run in this fixture during the bounded control-corruption injection.
		if _, e = db.ExecContext(ctx, `UPDATE lake_admission.collections SET retention_generation=NULL WHERE namespace=$1 AND tenant=$2 AND collection=$3`, warehouse, c.TenantID, c.CollectionID); e != nil {
			t.Fatal(e)
		}
		if e = a.ReleaseRetention(ctx, r); !errors.Is(e, lakerecords.ErrConflict) {
			t.Fatal("inconsistent gates released", e)
		}
		if _, e = db.ExecContext(ctx, `UPDATE lake_admission.collections SET retention_generation=$4 WHERE namespace=$1 AND tenant=$2 AND collection=$3`, warehouse, c.TenantID, c.CollectionID, r.Generation); e != nil {
			t.Fatal(e)
		}
		second := newQueueWrite(t, a, c, "one", `{"value":2}`)
		pending, e := a.Submit(ctx, []lakerecords.Write{second})
		if e != nil || pending[0].Complete {
			t.Fatal(pending, e)
		}
		retry, e := a.Submit(ctx, []lakerecords.Write{second})
		if e != nil || len(retry) != 1 || !sameReceipt(retry[0], pending[0]) {
			t.Fatal("pending retry", retry, e)
		}
		old, e := a.Submit(ctx, []lakerecords.Write{first})
		if e != nil || len(old) != 1 || !sameReceipt(old[0], firstReceipt) {
			t.Fatal("completed retry", old, e)
		}
		if worked, e := a.Step(ctx); worked || e != nil {
			t.Fatal("publisher crossed reservation", worked, e)
		}
		if _, e = a.RequestMaintenance(ctx, c, 0, spec); e != nil {
			t.Fatal(e)
		}
		if worked, e := a.MaintenanceStep(ctx, cmd); worked || e != nil {
			t.Fatal("maintenance crossed reservation", worked, e)
		}
		other := jsonprofile.Collection{TenantID: "independent-tenant", CollectionID: c.CollectionID}
		if e = store.EnsureCollection(ctx, other); e != nil {
			t.Fatal(e)
		}
		publishQueue(t, a, newQueueWrite(t, a, other, "one", `{"independent":true}`))
		checkHeld()
		uses(0)
		fault.armed.Store(8)
		if e = faultA.ReleaseRetention(ctx, r); !errors.Is(e, errOwnerReply) {
			t.Fatal("release reply loss", e)
		}
		release(r) // Idempotent reconciliation of both gates, not a new generation.
		if worked, e := a.MaintenanceStep(ctx, cmd); !worked || e != nil {
			t.Fatal("maintenance resume", worked, e)
		}
		step()
		waitReceipt(t, a, second, 2)
		checkHeld()
		uses(0)
		next, e := reserve()
		if e != nil {
			t.Fatal(e)
		}
		if e = a.ReleaseRetention(ctx, r); !errors.Is(e, lakerecords.ErrConflict) {
			t.Fatal("stale release", e)
		}
		release(next)
	})
	if t.Failed() {
		return
	}

	// Test barriers pause only this fixture's synchronous observer. Production
	// observers must not block. Cleanup releases barriers even on failed assertions.
	pause := func(phase string) (func(), <-chan error) {
		t.Helper()
		entered, gate, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(gate) }) }
		done := make(chan error, 1)
		t.Cleanup(func() {
			unblock()
			select {
			case <-exited:
			case <-time.After(10 * time.Second):
				t.Error("paused attempt did not exit")
			}
		})
		go func() {
			defer close(exited)
			_, e := a.Step(lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
				if e.Phase == phase && e.Started {
					close(entered)
					<-gate
				}
			}))
			done <- e
		}()
		select {
		case <-entered:
		case e := <-done:
			t.Fatal("attempt exited before barrier", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return unblock, done
	}
	t.Run("late-attempt-outlives-completed-batch", func(t *testing.T) {
		w := newQueueWrite(t, a, c, "one", `{"value":3}`)
		if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
			t.Fatal(e)
		}
		unblock, done := pause("publish")
		defer unblock()
		uses(1)
		refuse()
		ready()
		step()
		waitReceipt(t, a, w, 3)
		var active bool
		if e := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND active_batch IS NOT NULL)`, warehouse).Scan(&active); e != nil || active {
			t.Fatal("batch not completed", active, e)
		}
		uses(1)
		refuse() // Completed batch is not proof that the old worker exited.
		unblock()
		if e := <-done; e != nil {
			t.Fatal("late identical retry", e)
		}
		uses(0)
		r, e := reserve()
		if e != nil {
			t.Fatal(e)
		}
		release(r)
		checkHeld()
	})
	if t.Failed() {
		return
	}
	t.Run("unknown-publication-preserves-recovery", func(t *testing.T) {
		w := newQueueWrite(t, a, c, "one", `{"value":4}`)
		if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
			t.Fatal(e)
		}
		work, stop := context.WithCancel(ctx)
		_, e := a.Step(lakerecords.WithPublicationObserver(work, func(e lakerecords.PublicationEvent) {
			if e.Phase == "finish" && e.Started {
				stop()
			}
		}))
		stop()
		if e == nil {
			t.Fatal("unknown publication returned success")
		}
		uses(0)
		refuse() // No live invocation, but active recovery still needs files.
		got, e := store.Get(ctx, w.Key)
		if e != nil || string(got.Raw) != string(w.Raw) {
			t.Fatal("publication not visible", got, e)
		}
		ready()
		step()
		waitReceipt(t, a, w, 4)
		r, e := reserve()
		if e != nil {
			t.Fatal(e)
		}
		release(r)
	})
	if t.Failed() {
		return
	}
	t.Run("claim-and-cleanup-unknown-responses", func(t *testing.T) {
		w := newQueueWrite(t, a, c, "one", `{"value":5}`)
		if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
			t.Fatal(e)
		}
		fault.armed.Store(6)
		if _, e := faultA.Step(ctx); !errors.Is(e, errOwnerReply) {
			t.Fatal("claim response loss", e)
		}
		uses(0)
		refuse()
		ready()
		fault.armed.Store(9)
		if worked, e := faultA.Step(ctx); !worked || e != nil {
			t.Fatal("bounded cleanup reconciliation", worked, e)
		}
		waitReceipt(t, a, w, 5)
		uses(0)
		r, e := reserve()
		if e != nil {
			t.Fatal(e)
		}
		release(r)
	})
	if t.Failed() {
		return
	}
	t.Run("late-maintenance-outlives-completed-job", func(t *testing.T) {
		if _, e := a.RequestMaintenance(ctx, c, 1, spec); e != nil {
			t.Fatal(e)
		}
		entered, gate, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(gate) }) }
		defer unblock()
		done := make(chan error, 1)
		t.Cleanup(func() {
			unblock()
			select {
			case <-exited:
			case <-time.After(10 * time.Second):
				t.Error("maintenance attempt did not exit")
			}
		})
		go func() {
			defer close(exited)
			_, e := a.MaintenanceStep(ctx, handoffHook{MaintenanceExecutor: cmd, execute: func(ctx context.Context, j lakerecords.MaintenanceJob) (lakerecords.MaintenanceOutcome, error) {
				close(entered)
				<-gate
				return cmd.Execute(ctx, j)
			}})
			done <- e
		}()
		select {
		case <-entered:
		case e := <-done:
			t.Fatal("maintenance exited", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		uses(1)
		refuse()
		handoffReady(t, db, warehouse)
		if worked, e := a.MaintenanceStep(ctx, cmd); !worked || e != nil {
			t.Fatal("maintenance replay", worked, e)
		}
		j, e := a.Maintenance(ctx, c)
		if e != nil || !j.Complete {
			t.Fatal(j, e)
		}
		uses(1)
		refuse()
		unblock()
		if e = <-done; e != nil {
			t.Fatal(e)
		}
		uses(0)
		r, e := reserve()
		if e != nil {
			t.Fatal(e)
		}
		release(r)
		checkHeld()
	})
	if t.Failed() {
		return
	}
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	// Preserve uncertain cleanup as evidence. There is deliberately no timer sweep
	// or public retire-by-token operation; process fencing is a later gate.
	fault.armed.Store(10)
	w := newQueueWrite(t, a, c, "one", `{"value":6}`)
	if _, err = a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	if _, err = faultA.Step(ctx); !errors.Is(err, errOwnerReply) {
		t.Fatal("unknown cleanup", err)
	}
	fault.armed.Store(0)
	waitReceipt(t, a, w, 6)
	uses(1)
	refuse()
	fresh, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fresh.ReserveRetention(ctx, c, generation, options); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatal("reconstruction discarded unknown attempt", err)
	}
	t.Logf("MUTATION_PROTECTION_RESULT warehouse=%s generations=%d held_raw=true queued_writes_and_retries=true independent_tenant=true late_publication=true late_maintenance=true unknown_commit_recovered=true lost_gate_replies=true uncertain_cleanup_retained=1 physical_deletions=0", warehouse, generation)
}

func TestLakeMutationProtectionCapacity(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MUTATION_PROTECTION") != "1" {
		t.Skip("explicit mutation capacity fixture")
	}
	ctx := context.Background()
	warehouse, db, store, a, c := queueFixture(t)
	w := newQueueWrite(t, a, c, "one", `{"bounded":true}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	_, err := db.ExecContext(ctx, `INSERT INTO lake_admission.mutation_uses(namespace,scope,token,kind,generation) SELECT namespace,scope,lpad(i::text,48,'0'),'publication',1 FROM lake_admission.collections CROSS JOIN generate_series(1,$2) i WHERE namespace=$1`, warehouse, lakerecords.MaxMutationUses)
	if err != nil {
		t.Fatal(err)
	}
	if worked, e := a.Step(ctx); worked || e != nil {
		t.Fatal("attempt cap", worked, e)
	}
	if _, e := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true}); !errors.Is(e, lakerecords.ErrBackpressure) {
		t.Fatal("unknown attempts ignored", e)
	}
	var uses int
	var active bool
	if err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1),EXISTS(SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND active_batch IS NOT NULL)`, warehouse).Scan(&uses, &active); err != nil || uses != 64 || active {
		t.Fatal(uses, active, err)
	}
	other := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "healthy"}
	if err = store.EnsureCollection(ctx, other); err != nil {
		t.Fatal(err)
	}
	publishQueue(t, a, newQueueWrite(t, a, other, "one", `{"healthy":true}`))
	fmt.Printf("MUTATION_CAPACITY_RESULT warehouse=%s retained_synthetic_attempts=64 pending_records=1 physical_deletions=0\n", warehouse)
}
