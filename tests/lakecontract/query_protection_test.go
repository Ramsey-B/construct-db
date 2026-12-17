package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Finite read-side retention qualification. Reservations never execute deletion.
// The only forced expiry and synthetic abandoned execution belong to this new
// warehouse; retained prior failures and bucket objects are never modified.
func TestLakeQueryProtection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_QUERY_PROTECTION") != "1" {
		t.Skip("explicit durable query protection qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, control, store, a, c := queueFixture(t)
	startQueueWorker(t, a)
	write := func(raw string, revision int64) {
		key := jsonprofile.RecordKey{Collection: c, RecordID: "one"}
		w := lakerecords.Write{Key: key, OperationID: issueOperation(t, a, key), Raw: []byte(raw)}
		if _, e := a.Submit(ctx, []lakerecords.Write{w}); e != nil {
			t.Fatal(e)
		}
		waitReceipt(t, a, w, revision)
	}
	write(`{"value":1}`, 1)
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{"value": {Path: []string{"value"}, Type: "integer"}}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	check := func(reader *lakerecords.QueryReader, cut lakerecords.QueryCut, raw string) {
		got, e := reader.Execute(ctx, cut, cat, plan, limits)
		if e != nil || got.Count != 1 || len(got.Records) != 1 || got.Records[0].Raw != raw {
			t.Fatalf("held answer: %+v %v", got, e)
		}
	}
	check(r, cut, `{"value":1}`)
	reservation, e := a.ReserveRetention(ctx, c, 0)
	if e != nil || len(reservation.Protected) != 1 || reservation.Protected[0].SnapshotID != cut.Snapshots()[0].SnapshotID {
		t.Fatal(reservation, e)
	}
	// Reconstruct the controller and replay a lost reservation response.
	recovered, e := lakerecords.NewAdmission(control, store, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	replay, e := recovered.ReserveRetention(ctx, c, 0)
	if e != nil || !reflect.DeepEqual(replay, reservation) {
		t.Fatal("reservation recovery", replay, e)
	}
	if _, e = r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil); !errors.Is(e, lakerecords.ErrBackpressure) {
		t.Fatal("capture crossed reservation", e)
	}
	write(`{"value":2}`, 2) // No query-control lock blocks normal publication.
	check(r, cut, `{"value":1}`)
	if e = recovered.ReleaseRetention(ctx, reservation); e != nil {
		t.Fatal(e)
	}
	now, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	check(r, now, `{"value":2}`)
	if e = r.ReleaseCut(ctx, cut); e != nil {
		t.Fatal(e)
	}
	if _, e = r.Execute(ctx, cut, cat, plan, limits); !errors.Is(e, lakerecords.ErrQueryCut) {
		t.Fatal("released cut executed", e)
	}
	if e = r.ReleaseCut(ctx, now); e != nil {
		t.Fatal(e)
	}
	second, e := a.ReserveRetention(ctx, c, 1)
	if e != nil || len(second.Protected) != 0 {
		t.Fatal("released pins not reclaimed", second, e)
	}
	if e = a.ReleaseRetention(ctx, reservation); !errors.Is(e, lakerecords.ErrConflict) {
		t.Fatal("stale release", e)
	}
	if e = a.ReleaseRetention(ctx, second); e != nil {
		t.Fatal(e)
	}

	t.Run("atomic-vector", func(t *testing.T) {
		other := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "join-target"}
		if e := store.EnsureCollection(ctx, other); e != nil {
			t.Fatal(e)
		}
		gate, e := a.ReserveRetention(ctx, other, 0)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = r.Capture(ctx, c.TenantID, []string{c.CollectionID, other.CollectionID}, nil); !errors.Is(e, lakerecords.ErrBackpressure) {
			t.Fatal("partial vector admitted", e)
		}
		var n int
		if e = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1 AND until_at>clock_timestamp()`, warehouse).Scan(&n); e != nil || n != 0 {
			t.Fatal("partial capture persisted", n, e)
		}
		if e = a.ReleaseRetention(ctx, gate); e != nil {
			t.Fatal(e)
		}
		vector, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID, other.CollectionID}, nil)
		if e != nil || len(vector.Snapshots()) != 2 {
			t.Fatal(vector.Snapshots(), e)
		}
		// Expire the last scope in lock order to exercise rollback after the
		// first execution registration was staged in the same transaction.
		_, e = control.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.query_pins WHERE namespace=$1 ORDER BY scope DESC LIMIT 1)`, warehouse)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = r.Execute(ctx, vector, cat, plan, limits); !errors.Is(e, lakerecords.ErrQueryCut) {
			t.Fatal("partial execution admitted", e)
		}
		if e = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1`, warehouse).Scan(&n); e != nil || n != 0 {
			t.Fatal("partial execution persisted", n, e)
		}
		if e = r.ReleaseCut(ctx, vector); e != nil {
			t.Fatal(e)
		}
		// Start/release the same vector concurrently. Either admission wins
		// (exact result) or release wins (explicit refusal); neither may deadlock.
		for i := 0; i < 24; i++ {
			v, e := r.Capture(ctx, c.TenantID, []string{other.CollectionID, c.CollectionID}, nil)
			if e != nil {
				t.Fatal(e)
			}
			start := make(chan struct{})
			readDone := make(chan error, 1)
			releaseDone := make(chan error, 1)
			go func() {
				<-start
				got, e := r.Execute(ctx, v, cat, plan, limits)
				if e == nil && (len(got.Records) != 1 || got.Records[0].Raw != `{"value":2}`) {
					e = errors.New("wrong vector result")
				}
				readDone <- e
			}()
			go func() { <-start; releaseDone <- r.ReleaseCut(ctx, v) }()
			close(start)
			if e = <-readDone; e != nil && !errors.Is(e, lakerecords.ErrQueryCut) {
				t.Fatal("vector read/release race", e)
			}
			if e = <-releaseDone; e != nil {
				t.Fatal("vector release/read race", e)
			}
		}
	})

	t.Run("capture-intent", func(t *testing.T) {
		entered, resume := make(chan struct{}), make(chan struct{})
		load := func(ctx context.Context, _ string) (lakerecords.TableSnapshot, error) {
			close(entered)
			select {
			case <-ctx.Done():
				return lakerecords.TableSnapshot{}, ctx.Err()
			case <-resume:
				return now.Snapshots()[0].TableSnapshot, nil
			}
		}
		paused, e := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true})
		if e != nil {
			t.Fatal(e)
		}
		defer paused.Close()
		callCtx, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan error, 1)
		go func() { _, e := paused.Capture(callCtx, c.TenantID, []string{c.CollectionID}, nil); done <- e }()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if _, e = a.ReserveRetention(ctx, c, 2); !errors.Is(e, lakerecords.ErrBackpressure) {
			t.Fatal("cleanup crossed unfinished capture", e)
		}
		other := jsonprofile.Collection{TenantID: "other-tenant", CollectionID: c.CollectionID}
		independent, e := a.ReserveRetention(ctx, other, 0)
		if e != nil || len(independent.Protected) != 0 {
			t.Fatal("tenant leakage", e)
		}
		if e = a.ReleaseRetention(ctx, independent); e != nil {
			t.Fatal(e)
		}
		stop()
		if e = <-done; !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
		gate, e := a.ReserveRetention(ctx, c, 2)
		if e != nil || len(gate.Protected) != 0 {
			t.Fatal("failed capture leaked live pin", gate, e)
		}
		if e = a.ReleaseRetention(ctx, gate); e != nil {
			t.Fatal(e)
		}
	})

	for i, cancelRead := range []bool{false, true} {
		name := "active-release"
		if cancelRead {
			name = "active-cancellation"
		}
		t.Run(name, func(t *testing.T) {
			reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
			pinned, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if e != nil {
				t.Fatal(e)
			}
			opened, resume := make(chan struct{}), make(chan struct{})
			readCtx, stop := context.WithCancel(ctx)
			defer stop()
			readCtx = lakerecords.WithQueryEngineObserver(readCtx, func(event lakerecords.QueryEngineEvent) {
				if event.Phase == "open" {
					close(opened)
					<-resume
				}
			})
			done := make(chan error, 1)
			go func() {
				got, e := reader.Execute(readCtx, pinned, cat, plan, limits)
				if e == nil && (len(got.Records) != 1 || got.Records[0].Raw != `{"value":2}`) {
					e = errors.New("wrong result")
				}
				done <- e
			}()
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if e = reader.ReleaseCut(ctx, pinned); e != nil {
				close(resume)
				t.Fatal(e)
			}
			gate, e := a.ReserveRetention(ctx, c, int64(3+i))
			if e != nil || len(gate.Protected) != 1 {
				close(resume)
				t.Fatal("active expired read lost protection", gate, e)
			}
			if cancelRead {
				stop()
			}
			close(resume)
			e = <-done
			if (!cancelRead && e != nil) || (cancelRead && !errors.Is(e, context.Canceled)) {
				t.Fatal(e)
			}
			if e = a.ReleaseRetention(ctx, gate); e != nil {
				t.Fatal(e)
			}
		})
	}
	final, e := a.ReserveRetention(ctx, c, 5)
	if e != nil || len(final.Protected) != 0 {
		t.Fatal("finished uses retained", final, e)
	}
	if e = a.ReleaseRetention(ctx, final); e != nil {
		t.Fatal(e)
	}

	t.Run("capacity-and-abandoned-execution", func(t *testing.T) {
		bounded := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "bounded-empty"}
		if e := store.EnsureCollection(ctx, bounded); e != nil {
			t.Fatal(e)
		}
		reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
		var pins []lakerecords.QueryCut
		for i := 0; i < lakerecords.MaxProtectedCuts; i++ {
			p, e := reader.Capture(ctx, bounded.TenantID, []string{bounded.CollectionID}, nil)
			if e != nil {
				t.Fatal(i, e)
			}
			pins = append(pins, p)
			if i == 0 {
				// Fill only this synthetic cut's slots; no payload worker is
				// started for these test-only execution registrations.
				_, e = control.ExecContext(ctx, `INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) SELECT p.namespace,p.scope,p.token,'limit-test-'||g.i FROM lake_admission.query_pins p JOIN lake_admission.query_scopes s USING(namespace,scope) CROSS JOIN generate_series(1,16) g(i) WHERE p.namespace=$1 AND s.collection=$2`, warehouse, bounded.CollectionID)
				if e != nil {
					t.Fatal(e)
				}
				emptyCat := lakerecords.QueryCatalog{Tenant: bounded.TenantID, Collections: map[string]lakerecords.QueryCollection{bounded.CollectionID: {Fields: map[string]lakerecords.QueryField{}}}}
				emptyPlan := lakerecords.QueryPlan{Collection: bounded.CollectionID, Output: "left", Mode: "count"}
				if _, e = reader.Execute(ctx, p, emptyCat, emptyPlan, limits); !errors.Is(e, lakerecords.ErrBackpressure) {
					t.Fatal("execution limit bypass", e)
				}
				if _, e = control.ExecContext(ctx, `DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND execution LIKE 'limit-test-%'`, warehouse); e != nil {
					t.Fatal(e)
				}
			}
		}
		if _, e := reader.Capture(ctx, bounded.TenantID, []string{bounded.CollectionID}, nil); !errors.Is(e, lakerecords.ErrBackpressure) {
			t.Fatal("capacity bypass", e)
		}
		if e := reader.ReleaseCut(ctx, pins[0]); e != nil {
			t.Fatal(e)
		}
		if _, e := reader.Capture(ctx, bounded.TenantID, []string{bounded.CollectionID}, nil); e != nil {
			t.Fatal("no bounded reclaim", e)
		}
		// Simulate a worker whose completion is unknown. Never expire its active
		// execution based only on a wall-clock deadline.
		_, e := control.ExecContext(ctx, `INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) SELECT p.namespace,p.scope,p.token,'abandoned-test' FROM lake_admission.query_pins p JOIN lake_admission.query_scopes s USING(namespace,scope) WHERE p.namespace=$1 AND s.collection=$2 ORDER BY p.token LIMIT 1`, warehouse, bounded.CollectionID)
		if e != nil {
			t.Fatal(e)
		}
		_, e = control.ExecContext(ctx, `UPDATE lake_admission.query_pins p SET until_at='-infinity' FROM lake_admission.query_scopes s WHERE p.namespace=s.namespace AND p.scope=s.scope AND p.namespace=$1 AND s.collection=$2`, warehouse, bounded.CollectionID)
		if e != nil {
			t.Fatal(e)
		}
		gate, e := a.ReserveRetention(ctx, bounded, 0)
		if e != nil || len(gate.Protected) != 1 || gate.Protected[0].SnapshotID != 0 {
			t.Fatal("abandoned execution/empty-table protection", gate, e)
		}
		if e = a.ReleaseRetention(ctx, gate); e != nil {
			t.Fatal(e)
		}
		var count int
		if e = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins p JOIN lake_admission.query_scopes s USING(namespace,scope) WHERE p.namespace=$1 AND s.collection=$2`, warehouse, bounded.CollectionID).Scan(&count); e != nil || count != 1 {
			t.Fatal("unbounded expired history", count, e)
		}
	})
	wire, _ := json.Marshal(map[string]any{"warehouse": warehouse, "protected_capture": true, "held_raw_before_after_write": true, "retention_generation": final.Generation, "physical_deletions": 0, "max_pins_per_collection": lakerecords.MaxProtectedCuts, "abandoned_execution_retained": true})
	t.Logf("QUERY_PROTECTION_RESULT %s", wire)
}
