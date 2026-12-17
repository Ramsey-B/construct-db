package lakecontract

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Real PostgreSQL transactions with an injected client-side lost COMMIT reply.
// This is not a network-proxy test: server Commit finishes before the fault.
type ownerFaultConnector struct {
	driver.Connector
	armed       atomic.Int32
	afterCreate func()
}
type ownerFaultConn struct {
	driver.Conn
	fault *ownerFaultConnector
	stage int32
}
type ownerFaultTx struct {
	driver.Tx
	conn *ownerFaultConn
}

func (c *ownerFaultConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &ownerFaultConn{Conn: conn, fault: c}, nil
}
func (c *ownerFaultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.stage = 0
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &ownerFaultTx{Tx: tx, conn: c}, nil
}
func (c *ownerFaultConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	mutationFinish := strings.HasPrefix(q, "DELETE FROM lake_admission.mutation_uses")
	if mutationFinish && c.fault.armed.Load() == 10 {
		return nil, errOwnerReply
	}
	finish := strings.HasPrefix(q, "DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND token=")
	if finish && c.fault.armed.CompareAndSwap(5, 0) {
		return nil, errOwnerReply // Control unavailable before cleanup applies.
	}
	switch {
	case strings.HasPrefix(q, "INSERT INTO lake_admission.cleanup_plans"):
		c.stage = 19
	case strings.HasPrefix(q, "INSERT INTO lake_admission.cleanup_jobs"):
		c.stage = 11
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET state='expiring'"):
		c.stage = 12
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET state='expired'"):
		c.stage = 13
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET state='cancelled'"):
		c.stage = 14
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET frozen="):
		c.stage = 15
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET state='deleting'"):
		c.stage = 16
	case strings.HasPrefix(q, "UPDATE lake_admission.cleanup_jobs SET deleted_objects="):
		c.stage = 18
		if len(args) > 4 && args[4].Value == "settled" {
			c.stage = 17
		}
	case strings.HasPrefix(q, "INSERT INTO lake_admission.query_owners"):
		c.stage = 1
	case strings.HasPrefix(q, "INSERT INTO lake_admission.query_uses"):
		c.stage = 2
	case strings.HasPrefix(q, "DELETE FROM lake_admission.query_owners"):
		c.stage = 3
	case strings.HasPrefix(q, "UPDATE lake_admission.query_scopes SET generation="):
		c.stage = 7
	case strings.HasPrefix(q, "UPDATE lake_admission.query_scopes SET reserved=false"):
		c.stage = 8
	}
	result, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
	if err == nil && mutationFinish && c.fault.armed.CompareAndSwap(9, 0) {
		return nil, errOwnerReply
	}
	if err == nil && finish && c.fault.armed.CompareAndSwap(4, 0) {
		return nil, errOwnerReply // Successful autocommit cleanup reply lost.
	}
	return result, err
}
func (c *ownerFaultConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.HasPrefix(q, "INSERT INTO lake_admission.mutation_uses") {
		c.stage = 6
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

func (c *ownerFaultConn) CheckNamedValue(value *driver.NamedValue) error {
	if checker, ok := c.Conn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(value)
	}
	return driver.ErrSkip
}

var errOwnerReply = errors.New("injected lost owner transaction response")

type queryChildReady struct {
	ready chan struct{}
	once  sync.Once
}

func (w *queryChildReady) Write(b []byte) (int, error) {
	// The child emits one small write after engine open. Testing output is not
	// interpreted as readiness; no unbounded output buffering is needed.
	if strings.Contains(string(b), "QUERY_CHILD_ENGINE_OPEN") {
		w.once.Do(func() { close(w.ready) })
	}
	return len(b), nil
}

func (tx *ownerFaultTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	if tx.conn.stage == 1 && tx.conn.fault.afterCreate != nil {
		tx.conn.fault.afterCreate()
	}
	if tx.conn.stage != 0 && tx.conn.fault.armed.CompareAndSwap(tx.conn.stage, 0) {
		return errOwnerReply
	}
	return nil
}

func TestLakeQueryOwnerRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_QUERY_OWNER_RECOVERY") != "1" {
		t.Skip("explicit reader-owner recovery qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, control, store, a, c := queueFixture(t)
	startQueueWorker(t, a)
	key := jsonprofile.RecordKey{Collection: c, RecordID: "one"}
	w := lakerecords.Write{Key: key, OperationID: issueOperation(t, a, key), Raw: []byte(` {"value":9007199254740993} `)}
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	waitReceipt(t, a, w, 1)
	load := lakeQueryLoader(t, warehouse)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}
	limits := lakerecords.QueryLimits{Rows: 2, Bytes: 4096}
	counts := func() (owners, uses int) {
		t.Helper()
		err := control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1),(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1)`, warehouse).Scan(&owners, &uses)
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	newReader := func(a *lakerecords.Admission, reuse bool) *lakerecords.QueryReader {
		t.Helper()
		r, err := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: reuse})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
	capture := func(r *lakerecords.QueryReader) lakerecords.QueryCut {
		t.Helper()
		cut, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return cut
	}
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("drain/reuse=%v", reuse), func(t *testing.T) {
			r := newReader(a, reuse)
			cut := capture(r)
			entered, resume := make(chan struct{}), make(chan struct{})
			readCtx, stop := context.WithCancel(ctx)
			defer stop()
			readCtx = lakerecords.WithQueryEngineObserver(readCtx, func(e lakerecords.QueryEngineEvent) {
				if e.Phase == "open" {
					close(entered)
					<-resume
				}
			})
			result := make(chan error, 1)
			go func() { _, err := r.Execute(readCtx, cut, cat, plan, limits); result <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()
			closed := make(chan error, 1)
			go func() { closed <- r.Close() }()
			select {
			case err := <-closed:
				t.Fatal("closed paused reader", err)
			case <-time.After(30 * time.Millisecond):
			}
			if owners, uses := counts(); owners != 1 || uses != 1 {
				t.Fatal("paused protection lost", owners, uses)
			}
			close(resume)
			if err := <-result; err == nil {
				t.Fatal("canceled query returned success")
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
			if owners, uses := counts(); owners != 0 || uses != 0 {
				t.Fatal("drain leaked", owners, uses)
			}
			if _, err := r.Execute(ctx, cut, cat, plan, limits); !errors.Is(err, lakerecords.ErrQueryCut) {
				t.Fatal("late execution", err)
			}
			if _, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil); !errors.Is(err, lakerecords.ErrQueryCut) {
				t.Fatal("late capture", err)
			}
		})
	}

	pg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*pg)}
	faultDB := sql.OpenDB(fault)
	t.Cleanup(func() { faultDB.Close() })
	faultAdmission, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []int32{1, 2, 3, 4, 5} {
		t.Run(fmt.Sprintf("lost-control-commit/%d", stage), func(t *testing.T) {
			r := newReader(faultAdmission, false)
			cut := capture(r)
			var opens int
			observed := lakerecords.WithQueryEngineObserver(ctx, func(e lakerecords.QueryEngineEvent) {
				if e.Phase == "open" {
					opens++
				}
			})
			fault.armed.Store(stage)
			got, err := r.Execute(observed, cut, cat, plan, limits)
			if stage >= 4 {
				if !errors.Is(err, errOwnerReply) || got.Complete || len(got.Records) != 0 || opens != 1 {
					t.Fatal("cleanup failure returned data", got, err, opens)
				}
				owners, uses := counts()
				wantUses := 0
				if stage == 5 {
					wantUses = 1
				}
				if owners != 1 || uses != wantUses {
					t.Fatal("cleanup evidence", owners, uses)
				}
			} else if stage != 3 {
				if !errors.Is(err, errOwnerReply) || got.Complete || opens != 0 {
					t.Fatal("unknown admission reached engine", got, err, opens)
				}
				owners, uses := counts()
				wantUses := 0
				if stage == 2 {
					wantUses = 1
				}
				if owners != 1 || uses != wantUses {
					t.Fatal("committed evidence missing", owners, uses)
				}
			} else if err != nil || !got.Complete || len(got.Records) != 1 || got.Records[0].Raw != string(w.Raw) {
				t.Fatal("exact data", got, err)
			}
			err = r.Close()
			if stage == 3 && !errors.Is(err, errOwnerReply) || stage != 3 && err != nil {
				t.Fatal("close outcome", err)
			}
			if fault.armed.Load() != 0 {
				t.Fatal("fault not reached")
			}
			if err = r.Close(); err != nil {
				t.Fatal("retirement retry", err)
			}
			if owners, uses := counts(); owners != 0 || uses != 0 {
				t.Fatal("unknown outcome not recovered", owners, uses)
			}
		})
	}

	// Two independent children: retiring one must leave the other protected.
	var staleOwner string
	for round := 0; round < 2; round++ {
		children := make([]*lakerecords.QueryProcess, 2)
		commands := make([]*exec.Cmd, 2)
		ready := make([]chan struct{}, 2)
		stops := make([]context.CancelFunc, 2)
		for i := range children {
			childCtx, stop := context.WithCancel(ctx)
			stops[i] = stop
			defer stop()
			cmd := exec.Command(os.Args[0], "-test.run=^TestLakeQueryOwnerChild$", "-test.timeout=40s")
			commands[i] = cmd
			ready[i] = make(chan struct{})
			cmd.Stdout = &queryChildReady{ready: ready[i]}
			cmd.Env = append(os.Environ(), "LAKE_QUERY_OWNER_CHILD="+warehouse)
			children[i], err = a.StartQueryProcess(childCtx, cmd)
			if err != nil {
				t.Fatal(err)
			}
		}
		for _, ch := range ready {
			select {
			case <-ch:
			case <-ctx.Done():
				t.Fatal("child engine not ready", ctx.Err())
			}
		}
		deadline := time.NewTimer(15 * time.Second)
		tick := time.NewTicker(10 * time.Millisecond)
		for {
			owners, uses := counts()
			if owners == 2 && uses == 2 {
				break
			}
			select {
			case <-deadline.C:
				t.Fatal("children never registered", owners, uses)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-tick.C:
			}
		}
		deadline.Stop()
		tick.Stop()
		if err = control.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1 ORDER BY owner LIMIT 1`, warehouse).Scan(&staleOwner); err != nil {
			t.Fatal(err)
		}
		if err = children[0].Reconcile(ctx); !errors.Is(err, lakerecords.ErrConflict) {
			t.Fatal("live child retired", err)
		}
		// Force the pins' deadlines into the past: no timer may remove active uses.
		if _, err = control.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1`, warehouse); err != nil {
			t.Fatal(err)
		}
		reservation, err := a.ReserveRetention(ctx, c, int64(round))
		if err != nil || len(reservation.Protected) != 1 {
			t.Fatal("live child exclusions", reservation, err)
		}
		stops[0]()
		if err = children[0].Wait(); err == nil {
			t.Fatal("killed child succeeded")
		}
		if err = children[0].Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if owners, uses := counts(); owners != 1 || uses != 1 {
			t.Fatal("cross-owner retirement", owners, uses)
		}
		if err = commands[1].Process.Kill(); err != nil {
			t.Fatal(err)
		}
		if err = children[1].Wait(); err == nil {
			t.Fatal("killed child succeeded")
		}
		if owners, uses := counts(); owners != 0 || uses != 0 {
			t.Fatal("child recovery leaked", owners, uses)
		}
		if err = a.ReleaseRetention(ctx, reservation); err != nil {
			t.Fatal(err)
		}
	}
	stale, err := lakerecords.NewProcessQueryReader(a, load, staleOwner)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	cut := capture(stale)
	if _, err = stale.Execute(ctx, cut, cat, plan, limits); !errors.Is(err, lakerecords.ErrQueryCut) {
		t.Fatal("retired identity reopened", err)
	}
	if err = stale.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	reservation, err := a.ReserveRetention(ctx, c, 2)
	if err != nil || len(reservation.Protected) != 0 {
		t.Fatal("dead reader pins not reclaimable", reservation, err)
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	if owners, uses := counts(); owners != 0 || uses != 0 {
		t.Fatal("final control rows", owners, uses)
	}
	// A fresh process can run an exact query after interrupted predecessors.
	cmd := exec.Command(os.Args[0], "-test.run=^TestLakeQueryOwnerChild$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), "LAKE_QUERY_OWNER_CHILD="+warehouse, "LAKE_QUERY_OWNER_COMPLETE=1")
	child, err := a.StartQueryProcess(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err = child.Wait(); err != nil {
		t.Fatal("replacement query failed", err)
	}
	for _, lost := range []bool{false, true} {
		if lost {
			fault.armed.Store(1)
		}
		child, err = faultAdmission.StartQueryProcess(ctx, exec.Command("/nonexistent-query-test-worker"))
		if err == nil || child == nil {
			t.Fatal("failed launch acknowledged", err)
		}
		if lost && !errors.Is(err, errOwnerReply) {
			t.Fatal("create fault missed", err)
		}
		if err = child.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if owners, uses := counts(); owners != 0 || uses != 0 {
		t.Fatal("process cleanup leaked", owners, uses)
	}
	t.Logf("QUERY_OWNER_RECOVERY_RESULT warehouse=%s cases=drain_reused_and_fresh,lost_create_use_retire_commits,failed_and_unknown_finish,two_child_isolation,kill_reap,restart,stale_owner_refusal,failed_launch owners=0 uses=0 physical_deletions=0", warehouse)
}

func TestLakeQueryOwnerChild(t *testing.T) {
	warehouse := os.Getenv("LAKE_QUERY_OWNER_CHILD")
	if warehouse == "" {
		t.Skip("supervised child only")
	}
	control := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	r, err := lakerecords.NewProcessQueryReader(a, lakeQueryLoader(t, warehouse), os.Getenv(lakerecords.QueryProcessOwnerEnv))
	if err != nil {
		t.Fatal(err)
	}
	ctx := lakerecords.WithQueryEngineObserver(context.Background(), func(e lakerecords.QueryEngineEvent) {
		if e.Phase == "open" && os.Getenv("LAKE_QUERY_OWNER_COMPLETE") != "1" {
			fmt.Fprintln(os.Stdout, "QUERY_CHILD_ENGINE_OPEN")
			select {}
		} // Killed with engine + durable use live.
	})
	cut, err := r.Capture(ctx, "queue-tenant", []string{"queue-records"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: "queue-tenant", Collections: map[string]lakerecords.QueryCollection{"queue-records": {}}}
	got, err := r.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: "queue-records", Output: "left", Mode: "records"}, lakerecords.QueryLimits{Rows: 2, Bytes: 4096})
	if os.Getenv("LAKE_QUERY_OWNER_COMPLETE") == "1" {
		if err != nil || !got.Complete || len(got.Records) != 1 || got.Records[0].Raw != ` {"value":9007199254740993} ` {
			t.Fatal(got, err)
		}
		if err = r.Close(); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("child unexpectedly returned", err)
}
