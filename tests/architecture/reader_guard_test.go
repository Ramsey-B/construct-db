package architecture

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func guardConfig() authority.ReaderGuardConfig {
	c := authority.DefaultReaderGuardConfig()
	c.Lifetime = 10 * time.Second
	c.PollInterval = 20 * time.Millisecond
	return c
}
func guardSpec(t *testing.T, binding, ready, role, ns string) authority.ReaderProcess {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return authority.ReaderProcess{Path: exe, Args: []string{"-test.run=^TestAuthorityGuardReaderProcess$", "-test.v"}, Env: append(os.Environ(), "GUARD_ROLE="+role, "GUARD_BINDING="+binding, "GUARD_READY="+ready, "GUARD_NAMESPACE="+ns)}
}

// This helper owns the native engine. The separate supervisor role exists only
// to inject a real coordinator SIGKILL while its registered reader survives.
func TestAuthorityGuardReaderProcess(t *testing.T) {
	role := os.Getenv("GUARD_ROLE")
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || role == "" {
		t.Skip("guard subprocess only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Protocol fault fixtures need no native engine. Output is captured by the
	// parent, never forwarded as a result or diagnostic containing payload data.
	switch role {
	case "query-malformed":
		_, _ = os.Stdout.WriteString(`{"incomplete":true}`)
		os.Exit(0)
	case "query-overflow", "query-stderr":
		stream := os.Stdout
		if role == "query-stderr" {
			stream = os.Stderr
		}
		for i := 0; i < 600; i++ {
			_, _ = stream.WriteString(strings.Repeat("x", 4096))
		}
		os.Exit(0)
	case "query-failed-exit":
		_, _ = os.Stdout.WriteString(`{"version":1}`)
		os.Exit(2)
	}
	if role == "supervisor" {
		s, err := authority.Open(ctx, postgres(t), os.Getenv("GUARD_NAMESPACE"), os.Getenv("GUARD_BINDING"), authority.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		g, err := authority.OpenReaderGuard(ctx, s, guardConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err = g.RunProcess(ctx, "a", guardSpec(t, s.Binding, os.Getenv("GUARD_READY"), "reader", os.Getenv("GUARD_NAMESPACE"))); err != nil {
			t.Fatal(err)
		}
		return
	}
	db := openLake(t, ctx, os.Getenv("GUARD_BINDING"), false)
	if role == "query" || role == "query-budget" || role == "query-wrong-hash" {
		budget := authority.DefaultQueryBudget()
		if role == "query-budget" {
			budget.Operations = 1
		}
		var result bytes.Buffer
		if err := authority.ServeReaderQuery(ctx, db, budget, nil, os.Stdin, &result); err != nil {
			t.Fatal(err)
		}
		if role == "query-wrong-hash" {
			var changed authority.ReaderQueryResult
			if err := json.Unmarshal(result.Bytes(), &changed); err != nil {
				t.Fatal(err)
			}
			changed.RequestHash = "different-request"
			result.Reset()
			if err := json.NewEncoder(&result).Encode(changed); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := result.WriteTo(os.Stdout); err != nil {
			t.Fatal(err)
		}
		// The test harness otherwise appends PASS to stdout. Engine closure above
		// is explicit because os.Exit bypasses test cleanup and deferred calls.
		os.Exit(0)
	}
	q, err := authority.OpenQuerySession(ctx, db, "a", authority.DefaultQueryBudget())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	e, err := q.Inspect([]string{"r"})
	if err != nil {
		t.Fatal(err)
	}
	field := evidenceField(t, e, `$["number"]`)
	check := func() {
		t.Helper()
		got, err := q.NumericMatches(e.ID, field, "eq", exactValue)
		if err != nil || len(got) != 1 || got[0].Revision != 1 {
			t.Fatal("pinned reader changed", got, err)
		}
	}
	check()
	if err = publishGuardReady(os.Getenv("GUARD_READY"), os.Getpid()); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err = os.Stat(os.Getenv("GUARD_READY") + ".finish"); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Publish the complete PID with one rename. Creating/truncating the final file
// first lets the parent observe an empty or partial readiness signal.
func publishGuardReady(path string, pid int) error {
	file, err := os.CreateTemp(filepath.Dir(path), "guard-ready-")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if _, err = file.WriteString(strconv.Itoa(pid)); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

func TestGuardReadyAtomic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready")
	if err := publishGuardReady(path, 12345); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != "12345" {
		t.Fatal(string(b), err)
	}
	files, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(files) != 1 {
		t.Fatal("temporary readiness file leaked", files, err)
	}
}

func guardReady(t *testing.T, ctx context.Context, path string) int {
	t.Helper()
	var pid int
	awaitLearning(t, ctx, func() (bool, error) {
		b, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		pid, err = strconv.Atoi(string(b))
		return pid > 0, err
	})
	return pid
}

func TestAuthorityReaderGuardDrainAndExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "seed")
	drain(t, ctx, p, "a")
	if err := authority.InitializeReaderGuard(ctx, f.s, 1); err != nil {
		t.Fatal(err)
	}
	g, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(t.TempDir(), "reader.ready")
	spec := guardSpec(t, f.binding, ready, "reader", f.ns)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- g.RunProcess(worker, "a", spec) }()
	pid := guardReady(t, ctx, ready)
	if err = g.RunProcess(ctx, "b", spec); !errors.Is(err, authority.ErrCapacity) {
		t.Fatal("capacity bypassed", err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.RunProcess(ctx, "a", spec); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
		t.Fatal("drain admitted reader", err)
	}
	if _, err = g.BeginDrain(ctx); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
		t.Fatal("drain stolen", err)
	}
	s, err := g.DrainStatus(ctx, d)
	if err != nil || s.Registered != 1 || s.Quiescent {
		t.Fatal(s, err)
	}
	// Reader admission does not hold the authority or publication locks.
	mustWrite(t, ctx, f.s, "a", []records.Input{put("other", `2`)}, false, "during-drain")
	drain(t, ctx, p, "a")
	// A paused native process cannot cooperate with cancellation. The supervisor
	// must kill it and reap before removing its protection.
	if err = syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stop()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatal("reader not reaped", err)
	}
	s, err = g.DrainStatus(ctx, d)
	if err != nil || !s.Quiescent || s.Registered != 0 {
		t.Fatal(s, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err = g.EndDrain(ctx, d); !errors.Is(err, authority.ErrFenced) {
		t.Fatal("stale drain token accepted", err)
	}
	// Start failure releases only a known-unstarted child.
	bad := spec
	bad.Path = filepath.Join(t.TempDir(), "missing-executable")
	if err = g.RunProcess(ctx, "a", bad); err == nil {
		t.Fatal("missing executable succeeded")
	}
	d, err = g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s, err = g.DrainStatus(ctx, d)
	if err != nil || !s.Quiescent {
		t.Fatal("failed launch leaked", s, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	// Normal completion and server-side expiry both clean up automatically.
	for _, mode := range []string{"finish", "expire"} {
		ready = filepath.Join(t.TempDir(), mode)
		spec = guardSpec(t, f.binding, ready, "reader", f.ns)
		go func(spec authority.ReaderProcess) { done <- g.RunProcess(ctx, "a", spec) }(spec)
		pid = guardReady(t, ctx, ready)
		if mode == "finish" {
			if err = os.WriteFile(ready+".finish", nil, 0600); err != nil {
				t.Fatal(err)
			}
		} else {
			if err = syscall.Kill(pid, syscall.SIGSTOP); err != nil {
				t.Fatal(err)
			}
			if _, err = postgres(t).ExecContext(ctx, "UPDATE "+f.ns+".reader_registrations SET deadline=clock_timestamp()-interval '1 second'"); err != nil {
				t.Fatal(err)
			}
		}
		err = <-done
		if mode == "finish" && err != nil {
			t.Fatal(err)
		}
		if mode == "expire" && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		d, err = g.BeginDrain(ctx)
		if err != nil {
			t.Fatal(err)
		}
		s, err = g.DrainStatus(ctx, d)
		if err != nil || !s.Quiescent {
			t.Fatal(s, err)
		}
		if err = g.EndDrain(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	t.Log("READER_GUARD_RESULT durable_admission=true paused_reader_kill_and_reap=true automatic_expiry_termination=true stale_drain_fenced=true publication_during_drain=true; not physical GC authorization")
}

func TestAuthorityReaderGuardSupervisorCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	if os.Getenv("ARCHITECTURE_PROBE") == "1" {
		guardRuntimeStage(t, "before_fixture")
	}
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "seed")
	drain(t, ctx, p, "a")
	if err := authority.InitializeReaderGuard(ctx, f.s, 2); err != nil {
		t.Fatal(err)
	}
	g, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	guardRuntimeStage(t, "before_supervisor_start")
	ready := filepath.Join(t.TempDir(), "orphan.ready")
	spec := guardSpec(t, f.binding, ready, "supervisor", f.ns)
	cmd := exec.CommandContext(ctx, spec.Path, spec.Args...)
	cmd.Env = spec.Env
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	pid := guardReady(t, ctx, ready)
	guardRuntimeStage(t, "reader_ready")
	child, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	defer child.Kill()
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err == nil {
		t.Fatal("supervisor survived signal kill")
	}
	guardRuntimeStage(t, "supervisor_reaped")
	if err = syscall.Kill(pid, 0); err != nil {
		t.Fatal("reader did not survive supervisor crash", err)
	}
	if _, err = postgres(t).ExecContext(ctx, "UPDATE "+f.ns+".reader_registrations SET deadline=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	s, err := reopened.DrainStatus(ctx, d)
	if err != nil || s.Registered != 1 || s.Overdue != 1 || s.Quiescent {
		t.Fatal("expiry discarded orphan protection", s, err)
	}
	if err = reopened.RunProcess(ctx, "a", spec); !errors.Is(err, authority.ErrReaderAdmissionClosed) {
		t.Fatal(err)
	}
	// Even externally killing the orphan is not a durable, generation-bound proof
	// for another supervisor. There is deliberately no TTL/PID-based release API.
	if err = child.Kill(); err != nil {
		t.Fatal(err)
	}
	guardRuntimeStage(t, "orphan_kill_sent")
	s, err = reopened.DrainStatus(ctx, d)
	if err != nil || s.Quiescent {
		t.Fatal("orphan silently released", s, err)
	}
	t.Logf("READER_GUARD_CRASH_RESULT supervisor_sigkill=true expired_orphan_blocks=true gate_survives_reopen=true registrations=%d", s.Registered)
}

func guardRuntimeStage(t *testing.T, stage string) {
	t.Helper()
	// Only process counters, never raw records, connection strings or environment.
	b, err := json.Marshal(sampleNativeRuntime(t, stage))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("GUARD_RUNTIME_STAGE %s", b)
}

func TestAuthorityReaderGuardMetadataFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "seed")
	drain(t, ctx, p, "a")
	if err := authority.InitializeReaderGuard(ctx, f.s, 1); err != nil {
		t.Fatal(err)
	}
	g, err := authority.OpenReaderGuard(ctx, f.s, guardConfig())
	if err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(t.TempDir(), "metadata.ready")
	spec := guardSpec(t, f.binding, ready, "reader", f.ns)
	done := make(chan error, 1)
	go func() { done <- g.RunProcess(ctx, "a", spec) }()
	pid := guardReady(t, ctx, ready)
	// Hide only this fixture's registry to inject both polling and release errors;
	// preserve its data so restoration can prove the registration was not erased.
	pg := postgres(t)
	if _, err = pg.ExecContext(ctx, "ALTER TABLE "+f.ns+".reader_registrations RENAME TO reader_registrations_offline"); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err == nil {
		t.Fatal("metadata loss did not fail the request")
	}
	if err = syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatal("metadata failure left native reader alive", err)
	}
	if _, err = pg.ExecContext(ctx, "ALTER TABLE "+f.ns+".reader_registrations_offline RENAME TO reader_registrations"); err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s, err := g.DrainStatus(ctx, d)
	if err != nil || s.Registered != 1 || s.Quiescent {
		t.Fatal("failed release silently removed protection", s, err)
	}
	t.Log("READER_GUARD_METADATA_RESULT metadata_failure_kills_and_reaps=true failed_release_retains_protection=true")
}
