package lakecontract

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/lakerecords"
)

func TestLakeCleanupJob(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_JOB") != "1" {
		t.Skip("explicit durable metadata-expiration safety gate")
	}
	for _, mode := range []string{"response-loss", "delayed-worker", "cancel", "stale-base"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			warehouse, store, a, c, ids := scopedFixture(t, 0)
			cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
			if _, err := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data", SpecID: 0, Bucket: 0}); err != nil {
				t.Fatal(err)
			}
			if worked, err := a.MaintenanceStep(ctx, cmd); !worked || err != nil {
				t.Fatal(worked, err)
			}
			base := batchState(t, warehouse)
			want := compactRows(t, warehouse, base)
			reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
			cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if err != nil {
				t.Fatal(err)
			}
			engine, err := recordOpener(warehouse)(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			rows, err := engine.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?) WHERE snapshot_id != ?`, base.path, base.snapshot)
			if err != nil {
				t.Fatal(err)
			}
			var drop []int64
			for rows.Next() {
				var id int64
				if err = rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				drop = append(drop, id)
			}
			if err = errors.Join(rows.Err(), rows.Close()); err != nil {
				t.Fatal(err)
			}
			r, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
			if err != nil {
				t.Fatal(err)
			}
			load := lakeQueryLoader(t, warehouse)
			control := queueControl(t)
			restarted, err := lakerecords.NewAdmission(control, store, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
			if err != nil {
				t.Fatal(err)
			}
			fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*cfg)}
			faultDB := sql.OpenDB(fault)
			defer faultDB.Close()
			faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			fault.armed.Store(11)
			if j, e := faultA.PrepareCleanup(ctx, r, load, drop); !errors.Is(e, errOwnerReply) || j.Selection.Digest != "" {
				t.Fatal("lost preparation reply", j, e)
			}
			job, err := restarted.PrepareCleanup(ctx, r, func(context.Context, string) (lakerecords.TableSnapshot, error) {
				t.Error("replayed preparation reselected catalog")
				return lakerecords.TableSnapshot{}, errors.New("unexpected catalog access")
			}, drop)
			if err != nil || job.State != "prepared" || len(job.Selection.CandidateFiles) != 2 || len(job.Selection.RetainedPaths) != 0 || job.Selection.RetainedFiles != -1 || job.Selection.Reachability != "manifest-pages-v1" {
				t.Fatal("durable job", job, err)
			}
			oracle, e := a.PlanRetention(ctx, r, load, drop)
			if e != nil || !reflect.DeepEqual(oracle.CandidateFiles, job.Selection.CandidateFiles) || !reflect.DeepEqual(oracle.RetainedSnapshots, job.Selection.RetainedSnapshots) {
				t.Fatal("paged proof differs from independent full closure", e)
			}
			saved, err := restarted.CleanupJob(ctx, c)
			if err != nil || !reflect.DeepEqual(job, saved) {
				t.Fatal("reconstruction", err)
			}
			job.Selection.CandidateFiles[0] = "s3://other/forged.parquet"
			job, err = a.CleanupJob(ctx, c)
			if err != nil || !reflect.DeepEqual(job, saved) {
				t.Fatal("caller mutated durable selection", err)
			}
			if _, e := a.PrepareCleanup(ctx, r, load, drop[:1]); !errors.Is(e, lakerecords.ErrConflict) {
				t.Fatal("changed request accepted", e)
			}
			refuseRelease := func() {
				t.Helper()
				if e := a.ReleaseRetention(ctx, r); !errors.Is(e, lakerecords.ErrBackpressure) {
					t.Fatal("unresolved or active expiration released", e)
				}
			}
			refuseRelease()
			if mode == "cancel" {
				fault.armed.Store(14)
				if e := faultA.CancelCleanup(ctx, r); !errors.Is(e, errOwnerReply) {
					t.Fatal(e)
				}
				if e := a.CancelCleanup(ctx, r); e != nil {
					t.Fatal(e)
				}
				if _, e := a.ExpireCleanup(ctx, r, cmd); !errors.Is(e, lakerecords.ErrConflict) {
					t.Fatal("cancelled job dispatched", e)
				}
				if _, e := a.PrepareCleanup(ctx, r, load, drop); !errors.Is(e, lakerecords.ErrConflict) {
					t.Fatal("cancelled generation resurrected", e)
				}
				if e := a.ReleaseRetention(ctx, r); e != nil {
					t.Fatal(e)
				}
				next, e := a.ReserveRetention(ctx, c, r.Generation, lakerecords.RetentionOptions{ProtectMutations: true})
				if e != nil {
					t.Fatal(e)
				}
				if _, e = a.PrepareCleanup(ctx, next, load, drop); e != nil {
					t.Fatal("new generation after cancellation", e)
				}
				if e = a.CancelCleanup(ctx, next); e != nil {
					t.Fatal(e)
				}
				if e = a.ReleaseRetention(ctx, next); e != nil {
					t.Fatal(e)
				}
				t.Logf("CLEANUP_JOB_RESULT warehouse=%s mode=%s lost_prepare_reply=true cancelled_generation_fenced=true physical_deletions=0", warehouse, mode)
				return
			}
			if mode == "stale-base" {
				// Fault injection: bypass the authority with a metadata-only commit.
				if _, e := engine.ExecContext(ctx, "ALTER TABLE "+base.table+" ADD COLUMN cleanup_probe BIGINT"); e != nil {
					t.Fatal(e)
				}
				if _, e := a.ExpireCleanup(ctx, r, cmd); e == nil {
					t.Fatal("changed metadata base accepted")
				}
				refuseRelease()
				assertCompactRows(t, warehouse, base, want)
				t.Logf("CLEANUP_JOB_RESULT warehouse=%s mode=%s reservation_retained=true physical_deletions=0", warehouse, mode)
				return
			}
			var caught atomic.Int32
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			endpoint := catalogProxy(t, func(w http.ResponseWriter, req *http.Request) bool {
				if mode == "delayed-worker" && req.Method == "POST" && strings.Contains(req.URL.Path, "/tables/") && caught.CompareAndSwap(0, 1) {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
				return true
			}, func(resp *http.Response) error {
				if mode == "response-loss" && resp.Request.Method == "POST" && strings.Contains(resp.Request.URL.Path, "/tables/") && resp.StatusCode == 200 && caught.CompareAndSwap(0, 1) {
					resp.Body.Close()
					return fmt.Errorf("injected expiration commit reply loss")
				}
				return nil
			})
			faultCmd := handoffCommand(t, warehouse, endpoint, nil)
			if mode == "response-loss" {
				fault.armed.Store(12)
				if _, e := faultA.ExpireCleanup(ctx, r, cmd); !errors.Is(e, errOwnerReply) {
					t.Fatal("lost dispatch reply", e)
				}
				if batchState(t, warehouse).path != base.path {
					t.Fatal("dispatched after unknown control commit")
				}
				refuseRelease()
				if e := a.CancelCleanup(ctx, r); !errors.Is(e, lakerecords.ErrConflict) {
					t.Fatal("uncertain dispatch cancelled", e)
				}
				if _, e := a.ExpireCleanup(ctx, r, faultCmd); e == nil || caught.Load() != 1 {
					t.Fatal("missing commit-response fault", e)
				}
				refuseRelease()
				committed := batchState(t, warehouse)
				if committed.path == base.path || committed.snapshot != base.snapshot {
					t.Fatal("missing metadata-only commit")
				}
				fault.armed.Store(13)
				runCtx, stop := context.WithCancel(ctx)
				done := make(chan error, 1)
				var lost atomic.Int32
				go func() {
					done <- faultA.RunCleanupMetadata(runCtx, cmd, 10*time.Millisecond, func(e error) {
						if errors.Is(e, errOwnerReply) {
							lost.Add(1)
						}
					})
				}()
				for {
					var held bool
					if e := control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.collections WHERE namespace=$1 AND retention_generation IS NOT NULL)`, warehouse).Scan(&held); e != nil {
						stop()
						<-done
						t.Fatal(e)
					}
					if !held {
						break
					}
					select {
					case <-ctx.Done():
						stop()
						<-done
						t.Fatal(ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
				stop()
				<-done
				if lost.Load() != 1 {
					t.Fatal("automatic lost-completion recovery not exercised", lost.Load())
				}
				if batchState(t, warehouse).path != committed.path {
					t.Fatal("replay republished metadata")
				}
			} else {
				done := make(chan error, 1)
				go func() { _, e := a.ExpireCleanup(ctx, r, faultCmd); done <- e }()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if _, e := restarted.ExpireCleanup(ctx, r, cmd); e != nil {
					t.Fatal("replacement expiration", e)
				}
				refuseRelease() // job complete is not late-attempt completion
				unblock()
				if e := <-done; e != nil {
					t.Log("late attempt safely refused", e)
				}
			}
			job, err = a.CleanupJob(ctx, c)
			if err != nil || job.State != "expired" && job.State != "retained" {
				t.Fatal(job.State, err)
			}
			if err = a.ReleaseRetention(ctx, r); err != nil {
				t.Fatal(err)
			}
			current := batchState(t, warehouse)
			remaining, e := engine.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?) ORDER BY snapshot_id`, current.path)
			if e != nil {
				t.Fatal(e)
			}
			var retained []int64
			for remaining.Next() {
				var id int64
				if e = remaining.Scan(&id); e != nil {
					remaining.Close()
					t.Fatal(e)
				}
				retained = append(retained, id)
			}
			if e = errors.Join(remaining.Err(), remaining.Close()); e != nil || !reflect.DeepEqual(retained, job.Selection.RetainedSnapshots) {
				t.Fatal("independent snapshot-set verification", retained, e)
			}
			for _, path := range job.Selection.CandidateFiles {
				var n int
				if e = engine.QueryRowContext(ctx, `SELECT sum(octet_length(content)) FROM read_blob(?)`, path).Scan(&n); e != nil || n <= 0 {
					t.Fatal("metadata expiration removed payload", path, e)
				}
			}
			assertCompactRows(t, warehouse, current, want)
			assertCompactRows(t, warehouse, base, want) // exact immutable cut and all objects kept
			cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
			result, e := reader.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: c.CollectionID, Mode: "count", Output: "left"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
			if e != nil || result.Count != 63 {
				t.Fatal("held protected read", result, e)
			}
			w := newQueueWrite(t, a, c, ids[0][1], `{"after":"expiration"}`)
			publishQueue(t, a, w)
			got, e := store.Get(ctx, w.Key)
			if e != nil || string(got.Raw) != string(w.Raw) {
				t.Fatal("publication after expiration", e)
			}
			if _, e := a.ExpireCleanup(ctx, r, cmd); !errors.Is(e, lakerecords.ErrConflict) {
				t.Fatal("released job redispatched", e)
			}
			var uses, gates int
			if e = control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1),(SELECT count(*) FROM lake_admission.collections WHERE namespace=$1 AND retention_generation IS NOT NULL)`, warehouse).Scan(&uses, &gates); e != nil || uses != 0 || gates != 0 {
				t.Fatal("leftover uses/gates", uses, gates, e)
			}
			t.Logf("CLEANUP_JOB_RESULT warehouse=%s mode=%s candidates=%d retained_count_materialized=false full_closure_oracle=true durable_restart=true exact_held_and_current=true subsequent_write=true uses=0 gates=0 physical_deletions=0", warehouse, mode, len(job.Selection.CandidateFiles))
		})
	}
}
