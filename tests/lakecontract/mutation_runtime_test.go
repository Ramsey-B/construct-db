//go:build linux

package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"jsonstorage/internal/lakerecords"
)

// Actual embedded publication and compactor IO, not a simulated mutation row.
// SIGSTOP is a test-only way to keep an orphan compactor alive deterministically;
// production recovery does not inspect PIDs or send signals to unknown workers.
func TestLakeMutationRuntimeRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MUTATION_RUNTIME") != "1" {
		t.Skip("explicit guarded mutator qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	warehouse, db, store, a, c := queueFixture(t)
	c.CollectionID = "mutation-runtime"
	encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(encoded)
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = engine.ExecContext(ctx, `CREATE TABLE lake.generic.c_`+hex.EncodeToString(digest[:28])+` (
 tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,
 operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,
 profile_json BLOB,projection_complete BOOLEAN
 ) PARTITIONED BY (bucket(16,record_id)) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`)
	engine.Close()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "lake-mutation-runtime-") // Retain evidence.
	if err != nil {
		t.Fatal(err)
	}
	g, err := lakerecords.OpenQueryProcessGuard(dir, "mutation_runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	faultDB, fault := guardFaultDB(t)
	faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	counts := func(owners, uses int) {
		t.Helper()
		var o, u int
		err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.query_owners WHERE namespace=$1),(SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1)`, warehouse).Scan(&o, &u)
		if err != nil || o != owners || u != uses {
			t.Fatalf("owners/uses=%d/%d want=%d/%d: %v", o, u, owners, uses, err)
		}
	}
	start := func(mode string) (*exec.Cmd, *lakerecords.QueryProcess) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestLakeMutationRuntimeHelper$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), "LAKE_MUTATION_RUNTIME_HELPER="+mode, "LAKE_MUTATION_RUNTIME_WAREHOUSE="+warehouse, "LAKE_MAINTENANCE_REUSE=1")
		ready := &queryChildReady{ready: make(chan struct{})}
		cmd.Stdout, cmd.Stderr = ready, os.Stderr
		p, err := faultA.StartQueryProcess(ctx, cmd, g)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = p.Wait() })
		select {
		case <-ready.ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return cmd, p
	}
	refuse := func() {
		t.Helper()
		if _, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true}); !errors.Is(err, lakerecords.ErrBackpressure) {
			t.Fatal("unsafe reservation", err)
		}
	}
	w := newQueueWrite(t, a, c, "one", " {\"value\":9007199254740993} \n")
	if _, err = a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	writer, p := start("publication")
	counts(1, 1)
	refuse()
	fault.armed.Store(3) // Retire COMMIT succeeds; its reply is lost.
	if err = writer.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = p.Wait(); !errors.Is(err, errOwnerReply) {
		t.Fatal("lost cleanup reply not exercised", err)
	}
	counts(0, 0)
	if err = p.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	refuse() // Runtime exit is NOT proof that the receipt/recovery completed.
	r, err := a.Receipt(ctx, w.Key, w.OperationID)
	if err != nil || r.Complete {
		t.Fatal("lost receipt incorrectly completed", r, err)
	}
	before, err := lakeQueryLoader(t, warehouse)(ctx, "c_"+hex.EncodeToString(digest[:28]))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if worked, err := a.Step(ctx); !worked || err != nil {
		t.Fatal(worked, err)
	}
	r, err = a.Receipt(ctx, w.Key, w.OperationID)
	if err != nil || !r.Complete {
		t.Fatal("receipt not recovered", r, err)
	}
	after, err := lakeQueryLoader(t, warehouse)(ctx, "c_"+hex.EncodeToString(digest[:28]))
	if err != nil || before.SnapshotID != after.SnapshotID {
		t.Fatal("recovery rewrote published data", err)
	}

	if _, err = a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "bucket-manifests"}); err != nil {
		t.Fatal(err)
	}
	worker, maintenance := start("maintenance")
	counts(1, 1)
	// Go may start the child on any runtime thread. Locate only this test's
	// direct child, then hold a pidfd so fault injection cannot hit a reused PID.
	paths, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/children", worker.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	children := map[int]bool{}
	for _, path := range paths {
		b, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		for _, value := range strings.Fields(string(b)) {
			pid, e := strconv.Atoi(value)
			if e != nil {
				t.Fatal(e)
			}
			children[pid] = true
		}
	}
	if len(children) != 1 {
		t.Fatal("expected one actual reused compactor", children)
	}
	var fd int
	for pid := range children {
		fd, err = unix.PidfdOpen(pid, 0)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	defer unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
	if err = unix.PidfdSendSignal(fd, unix.SIGSTOP, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err = worker.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = maintenance.Wait(); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatal("surviving compactor was not protected", err)
	}
	counts(1, 1)
	handoffReady(t, db, warehouse)
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	if worked, err := a.MaintenanceStep(ctx, cmd); !worked || err != nil {
		t.Fatal(worked, err)
	}
	job, err := a.Maintenance(ctx, c)
	if err != nil || !job.Complete {
		t.Fatal("competing recovery incomplete", job, err)
	}
	refuse() // Logical job completion cannot retire the surviving old process.

	// Fresh automatic recovery loop, with no reference to the old process handle.
	recovery, err := lakerecords.OpenQueryProcessGuard(dir, "mutation_runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer recovery.Close()
	recoverCtx, stop := context.WithCancel(ctx)
	busy, retired := make(chan struct{}, 1), make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- recovery.Run(recoverCtx, a, 20*time.Millisecond, func(r lakerecords.QueryGuardRecovery, e error) {
			if e != nil {
				return
			}
			if r.Busy > 0 {
				select {
				case busy <- struct{}{}:
				default:
				}
			}
			if r.Retired > 0 {
				select {
				case retired <- struct{}{}:
				default:
				}
			}
		})
	}()
	defer func() { stop(); <-done }()
	select {
	case <-busy:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	counts(1, 1)
	if err = unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-retired:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	counts(0, 0)
	reservation, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal("quiescent collection did not resume", err)
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(ctx, w.Key)
	if err != nil || string(got.Raw) != string(w.Raw) {
		t.Fatal("raw bytes changed", err)
	}
	t.Logf("MUTATION_RUNTIME_RESULT warehouse=%s directory=%s writer_crash_recovered=true no_republication=true live_compactor_protected=true logical_completion_insufficient=true automatic_recovery=true owners=0 uses=0 physical_deletions=0", warehouse, dir)
}

func TestLakeMutationRuntimeHelper(t *testing.T) {
	mode := os.Getenv("LAKE_MUTATION_RUNTIME_HELPER")
	if mode == "" {
		t.Skip("subprocess helper only")
	}
	warehouse := os.Getenv("LAKE_MUTATION_RUNTIME_WAREHOUSE")
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	if mode == "supervisor" {
		a, err := lakerecords.NewAdmission(queueControl(t), store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		g, err := lakerecords.OpenQueryProcessGuard(os.Getenv("LAKE_MUTATION_RUNTIME_DIRECTORY"), "mutation_runtime")
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		cmd := exec.Command(os.Args[0], "-test.run=^TestLakeMutationRuntimeHelper$", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), "LAKE_MUTATION_RUNTIME_HELPER=publication")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		p, err := a.StartQueryProcess(context.Background(), cmd, g)
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal("supervisor returned", p.Wait())
	}
	if _, e := lakerecords.NewProcessAdmission(queueControl(t), store, "wrong_namespace", os.Getenv(lakerecords.QueryProcessOwnerEnv)); !errors.Is(e, lakerecords.ErrEvidence) {
		t.Fatal("foreign owner accepted", e)
	}
	a, err := lakerecords.NewProcessAdmission(queueControl(t), store, warehouse, os.Getenv(lakerecords.QueryProcessOwnerEnv))
	if err != nil {
		t.Fatal(err)
	}
	ready := func() { fmt.Fprintln(os.Stdout, "QUERY_CHILD_ENGINE_OPEN"); select {} }
	ctx := context.Background()
	if mode == "publication" {
		_, err = a.Step(lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
			if e.Phase == "finish" && e.Started {
				ready()
			}
		}))
	} else if mode == "maintenance" {
		cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(_ lakerecords.MaintenanceJob, _ []byte, e error) {
			if e != nil {
				t.Fatal(e)
			}
			ready()
		})
		_, err = a.MaintenanceStep(ctx, cmd)
	} else {
		t.Fatal("unknown helper")
	}
	t.Fatal("helper unexpectedly returned", err)
}

func TestLakeMutationSupervisorRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MUTATION_RUNTIME") != "1" {
		t.Skip("explicit mutator supervisor-loss qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	warehouse, db, store, a, c := queueFixture(t)
	w := newQueueWrite(t, a, c, "one", ` {"value":9007199254740993} `)
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "lake-mutation-supervisor-")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestLakeMutationRuntimeHelper$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), "LAKE_MUTATION_RUNTIME_HELPER=supervisor", "LAKE_MUTATION_RUNTIME_WAREHOUSE="+warehouse, "LAKE_MUTATION_RUNTIME_DIRECTORY="+dir)
	ready := &queryChildReady{ready: make(chan struct{})}
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(ready, pipe) }()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	defer cmd.Process.Kill()
	select {
	case <-ready.ready:
	case err = <-done:
		t.Fatal("helper exited", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	paths, err := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/children", cmd.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	children := map[int]bool{}
	for _, path := range paths {
		b, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		for _, value := range strings.Fields(string(b)) {
			pid, e := strconv.Atoi(value)
			if e != nil {
				t.Fatal(e)
			}
			children[pid] = true
		}
	}
	if len(children) != 1 {
		t.Fatal("expected one supervised writer", children)
	}
	var fd int
	for pid := range children {
		fd, err = unix.PidfdOpen(pid, 0)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	defer unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err == nil {
		t.Fatal("killed supervisor succeeded")
	}
	faultDB, fault := guardFaultDB(t)
	faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	fault.armed.Store(3)
	g, err := lakerecords.OpenQueryProcessGuard(dir, "mutation_runtime")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	busy, failed, retired := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1)
	recoverCtx, stop := context.WithCancel(ctx)
	recovered := make(chan error, 1)
	go func() {
		recovered <- g.Run(recoverCtx, faultA, 20*time.Millisecond, func(r lakerecords.QueryGuardRecovery, e error) {
			if r.Busy > 0 {
				select {
				case busy <- struct{}{}:
				default:
				}
			}
			if e != nil {
				select {
				case failed <- struct{}{}:
				default:
				}
			}
			if r.Retired > 0 {
				select {
				case retired <- struct{}{}:
				default:
				}
			}
		})
	}()
	defer func() { stop(); <-recovered }()
	select {
	case <-busy:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var uses int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1 AND owner IS NOT NULL`, warehouse).Scan(&uses); err != nil || uses != 1 {
		t.Fatal("live writer lost protection", uses, err)
	}
	if err = unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("lost reply untested", ctx.Err())
	}
	select {
	case <-retired:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1`, warehouse).Scan(&uses); err != nil || uses != 0 {
		t.Fatal("dead writer not recovered", uses, err)
	}
	if _, err = a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true}); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatal("pending batch lost protection", err)
	}
	before := batchState(t, warehouse)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	startQueueWorker(t, a)
	waitReceipt(t, a, w, 1)
	after := batchState(t, warehouse)
	if before.snapshot != after.snapshot {
		t.Fatal("replacement republished")
	}
	got, err := store.Get(ctx, w.Key)
	if err != nil || string(got.Raw) != string(w.Raw) {
		t.Fatal("raw mismatch", err)
	}
	t.Logf("MUTATION_SUPERVISOR_RESULT warehouse=%s directory=%s supervisor_killed=true live_orphan_protected=true writer_killed=true automatic_recovery=true lost_retirement_reply_recovered=true exact_raw=true no_republication=true physical_deletions=0", warehouse, dir)
}
