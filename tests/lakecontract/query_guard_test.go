//go:build linux

package lakecontract

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"golang.org/x/sys/unix"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func guardFaultDB(t *testing.T) (*sql.DB, *ownerFaultConnector) {
	t.Helper()
	config, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*config)}
	db := sql.OpenDB(fault)
	t.Cleanup(func() { db.Close() })
	return db, fault
}

// Only this test uses reported PIDs to inject faults into its own live helper.
// Production recovery neither records nor probes PIDs.
func TestLakeQuerySupervisorRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_QUERY_SUPERVISOR_RECOVERY") != "1" {
		t.Skip("explicit supervisor-loss qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse, control, _, a, c := queueFixture(t)
	startQueueWorker(t, a)
	key := jsonprofile.RecordKey{Collection: c, RecordID: "one"}
	w := lakerecords.Write{Key: key, OperationID: issueOperation(t, a, key), Raw: []byte(` {"value":9007199254740993} `)}
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	waitReceipt(t, a, w, 1)
	dir, err := os.MkdirTemp("", "lake-query-runtime-") // Retain failure artifacts.
	if err != nil {
		t.Fatal(err)
	}
	guard, err := lakerecords.OpenQueryProcessGuard(dir, "test_runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	command := func(mode string) *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLakeQueryGuardHelper$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), "LAKE_QUERY_GUARD_HELPER="+mode, "LAKE_QUERY_GUARD_WAREHOUSE="+warehouse, "LAKE_QUERY_GUARD_DIRECTORY="+dir)
		return cmd
	}
	start := func(cmd *exec.Cmd) (<-chan string, <-chan error) {
		t.Helper()
		pipe, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines, done := make(chan string, 32), make(chan error, 1)
		go func() {
			scanner := bufio.NewScanner(pipe)
			for scanner.Scan() {
				lines <- scanner.Text()
			}
			close(lines)
		}()
		go func() { done <- cmd.Wait() }()
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		return lines, done
	}
	await := func(lines <-chan string, prefix string) string {
		t.Helper()
		for {
			select {
			case line, ok := <-lines:
				if !ok {
					t.Fatal("helper exited before", prefix)
				}
				if strings.HasPrefix(line, prefix) {
					return strings.TrimPrefix(line, prefix)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	counts := func(owners, uses int) {
		t.Helper()
		var o, u int
		err := control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1),(SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1)`, warehouse).Scan(&o, &u)
		if err != nil || o != owners || u != uses {
			t.Fatalf("owners/uses %d/%d want %d/%d: %v", o, u, owners, uses, err)
		}
	}
	supervisor := command("supervisor")
	lines, stopped := start(supervisor)
	pid, err := strconv.Atoi(await(lines, "GUARD_CHILD_READY "))
	if err != nil {
		t.Fatal(err)
	}
	orphan, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(orphan)
	killOrphan := func() error { return unix.PidfdSendSignal(orphan, unix.SIGKILL, nil, 0) }
	orphanAlive := true
	defer func() {
		if orphanAlive {
			_ = killOrphan()
		}
	}()
	counts(1, 1)
	var owner string
	if err = control.QueryRowContext(ctx, `SELECT owner FROM lake_admission.query_owners WHERE namespace=$1`, warehouse).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, owner+".guard")
	if err = supervisor.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = <-stopped; err == nil {
		t.Fatal("killed supervisor succeeded")
	}
	// New handle/process identity; no retained supervisor object or OS Wait for
	// its child is available. The kernel lock must survive the supervisor kill.
	recovered, err := lakerecords.OpenQueryProcessGuard(dir, "test_runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	cycle := func() (out lakerecords.QueryGuardRecovery, err error) {
		// A one-item page has an empty wrap pass; do not equate that with
		// successful retirement. Check a bounded full cursor cycle.
		for i := 0; i < 3; i++ {
			r, e := recovered.Recover(ctx, a, 1)
			if r.Scanned > 2 {
				t.Fatal("unbounded recovery pass", r)
			}
			out.Scanned += r.Scanned
			out.Busy += r.Busy
			out.Retired += r.Retired
			out.Blocked += r.Blocked
			err = errors.Join(err, e)
		}
		return
	}
	for i := 0; i < 3; i++ {
		r, err := cycle()
		if err != nil || r.Busy < 1 || r.Retired != 0 {
			t.Fatal("live orphan released", r, err)
		}
		counts(1, 1)
	}
	// A missing or copied replacement inode is NOT proof that its reader died.
	if err = os.Rename(path, path+".held"); err != nil {
		t.Fatal(err)
	}
	if r, e := cycle(); e == nil || r.Blocked == 0 {
		t.Fatal("missing guard released", r, e)
	}
	bytes, err := os.ReadFile(path + ".held")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	if r, e := cycle(); e == nil || r.Blocked == 0 {
		t.Fatal("copied inode released", r, e)
	}
	if err = os.Rename(path, path+".rejected-copy"); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(path+".held", path); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	// An attached reader without the inherited descriptor must fail before IO.
	stale, err := lakerecords.NewProcessQueryReader(a, lakeQueryLoader(t, warehouse), owner)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := stale.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
	if _, err = stale.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "records"}, lakerecords.QueryLimits{Rows: 2, Bytes: 4096}); !errors.Is(err, lakerecords.ErrQueryCut) {
		t.Fatal("unguarded attach", err)
	}
	if err = stale.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	_ = stale.Close()
	// A second live owner must survive automatic retirement of the orphan.
	otherCtx, otherCancel := context.WithCancel(ctx)
	defer otherCancel()
	other := command("worker")
	ready := &queryChildReady{ready: make(chan struct{})}
	other.Stdout = ready
	otherProcess, err := a.StartQueryProcess(otherCtx, other, guard)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	counts(2, 2)
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	reservation, err := a.ReserveRetention(ctx, c, 0)
	if err != nil || len(reservation.Protected) != 1 {
		t.Fatal("orphan protection absent", reservation, err)
	}
	// Real fresh recovery process. Its first successful retirement loses its
	// SQL acknowledgment; the same autonomous loop must later clean its file.
	reaper := command("reaper-lost-reply")
	reaperLines, reaperDone := start(reaper)
	await(reaperLines, "GUARD_RECOVERY_BUSY")
	counts(2, 2)
	if err = killOrphan(); err != nil {
		t.Fatal(err)
	}
	orphanAlive = false
	await(reaperLines, "GUARD_RECOVERY_FAULT")
	await(reaperLines, "GUARD_RECOVERED")
	if err = <-reaperDone; err != nil {
		t.Fatal("fresh reaper", err)
	}
	counts(1, 1)
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retired guard remains", err)
	}
	otherCancel()
	if err = otherProcess.Wait(); err == nil {
		t.Fatal("canceled child succeeded")
	}
	counts(0, 0)
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	reservation, err = a.ReserveRetention(ctx, c, 1)
	if err != nil || len(reservation.Protected) != 0 {
		t.Fatal("dead readers still exclude snapshots", reservation, err)
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}

	// Supervisor dies after real owner commit, before any child can launch.
	before := command("prelaunch")
	beforeLines, beforeDone := start(before)
	await(beforeLines, "GUARD_PRELAUNCH")
	counts(1, 0)
	if err = before.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = <-beforeDone; err == nil {
		t.Fatal("killed prelaunch supervisor succeeded")
	}
	reaper = command("reaper")
	reaperLines, reaperDone = start(reaper)
	await(reaperLines, "GUARD_RECOVERED")
	if err = <-reaperDone; err != nil {
		t.Fatal(err)
	}
	counts(0, 0)

	// Fresh guarded worker can answer exactly after predecessor recovery.
	fresh, err := a.StartQueryProcess(ctx, command("complete"), guard)
	if err != nil {
		t.Fatal(err)
	}
	if err = fresh.Wait(); err != nil {
		t.Fatal("replacement exact query", err)
	}
	counts(0, 0)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".guard") {
			t.Fatal("unreclaimed guard", entry.Name())
		}
	}
	t.Logf("QUERY_SUPERVISOR_RECOVERY_RESULT warehouse=%s directory=%s supervisor_kills=2 live_orphan_protected=true independent_owner_preserved=true automatic_fresh_process_recovery=true lost_cleanup_recovered=true exact_replacement=true owners=0 uses=0 physical_deletions=0", warehouse, dir)
}

func TestLakeQueryGuardHelper(t *testing.T) {
	mode := os.Getenv("LAKE_QUERY_GUARD_HELPER")
	if mode == "" {
		t.Skip("subprocess helper only")
	}
	warehouse := os.Getenv("LAKE_QUERY_GUARD_WAREHOUSE")
	control := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	var fault *ownerFaultConnector
	if mode == "prelaunch" || mode == "reaper-lost-reply" {
		control, fault = guardFaultDB(t)
	}
	if mode == "prelaunch" {
		fault.afterCreate = func() { fmt.Fprintln(os.Stdout, "GUARD_PRELAUNCH"); select {} }
	}
	if mode == "reaper-lost-reply" {
		fault.armed.Store(3)
	}
	a, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if mode == "supervisor" || mode == "prelaunch" || strings.HasPrefix(mode, "reaper") {
		g, err := lakerecords.OpenQueryProcessGuard(os.Getenv("LAKE_QUERY_GUARD_DIRECTORY"), "test_runtime")
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		if strings.HasPrefix(mode, "reaper") {
			busy, failed, done := false, false, false
			err = g.Run(ctx, a, 20*time.Millisecond, func(r lakerecords.QueryGuardRecovery, e error) {
				if r.Busy > 0 && !busy {
					busy = true
					fmt.Fprintln(os.Stdout, "GUARD_RECOVERY_BUSY")
				}
				if e != nil && !failed {
					failed = true
					fmt.Fprintln(os.Stdout, "GUARD_RECOVERY_FAULT")
				}
				if r.Retired > 0 {
					done = true
					fmt.Fprintln(os.Stdout, "GUARD_RECOVERED")
					cancel()
				}
			})
			if !done || !errors.Is(err, context.Canceled) || mode == "reaper-lost-reply" && !failed {
				t.Fatal("autonomous recovery", done, failed, err)
			}
			return
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestLakeQueryGuardHelper$", "-test.timeout=50s")
		cmd.Env = append(os.Environ(), "LAKE_QUERY_GUARD_HELPER=worker")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		child, err := a.StartQueryProcess(ctx, cmd, g)
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal("supervisor unexpectedly returned", child.Wait())
	}
	r, err := lakerecords.NewProcessQueryReader(a, lakeQueryLoader(t, warehouse), os.Getenv(lakerecords.QueryProcessOwnerEnv))
	if err != nil {
		t.Fatal(err)
	}
	ctx = lakerecords.WithQueryEngineObserver(ctx, func(e lakerecords.QueryEngineEvent) {
		if e.Phase == "open" && mode != "complete" {
			fmt.Fprintf(os.Stdout, "GUARD_CHILD_READY %d\nQUERY_CHILD_ENGINE_OPEN\n", os.Getpid())
			select {}
		}
	})
	cut, err := r.Capture(ctx, "queue-tenant", []string{"queue-records"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: "queue-tenant", Collections: map[string]lakerecords.QueryCollection{"queue-records": {}}}
	got, err := r.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: "queue-records", Output: "left", Mode: "records"}, lakerecords.QueryLimits{Rows: 2, Bytes: 4096})
	if mode != "complete" || err != nil || !got.Complete || len(got.Records) != 1 || got.Records[0].Raw != ` {"value":9007199254740993} ` {
		t.Fatal("exact replacement", got, err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
}
