package architecture

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

// This reduction is intentionally not part of the ordinary authority suite.
// Each mode adds one layer; it is not equivalent to the original failed test.
func runtimeProbeConfig() (string, int, int, int, error) {
	mode := os.Getenv("PROBE_RUNTIME_MODE")
	if mode != "process" && mode != "engine" && mode != "extensions" {
		return "", 0, 0, 0, fmt.Errorf("invalid runtime probe mode")
	}
	values := []int{}
	for _, key := range []string{"PROBE_RUNTIME_WORKERS", "PROBE_RUNTIME_CYCLES", "PROBE_RUNTIME_THREADS"} {
		n, err := strconv.Atoi(os.Getenv(key))
		if err != nil {
			return "", 0, 0, 0, err
		}
		values = append(values, n)
	}
	if values[0] < 1 || values[0] > 4 || values[1] < 1 || values[1] > 100 || values[2] < 1 || values[2] > 2 {
		return "", 0, 0, 0, fmt.Errorf("runtime probe bounds")
	}
	return mode, values[0], values[1], values[2], nil
}

func TestRuntimeProbeChild(t *testing.T) {
	if os.Getenv("PROBE_RUNTIME_CHILD") != "1" || os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("explicit diagnostic child only")
	}
	mode, _, _, threads, err := runtimeProbeConfig()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("RUNTIME_PHASE %+v", sampleNativeRuntime(t, "child_started"))
	if mode == "process" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := authority.OpenPrivateLakeEngine(authority.LakeEngineLimits{Threads: threads, MemoryMB: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	t.Logf("RUNTIME_PHASE %+v", sampleNativeRuntime(t, "engine_opened"))
	if mode == "extensions" {
		for _, stmt := range []string{"SET autoinstall_known_extensions=false", "SET autoload_known_extensions=false", "LOAD ducklake", "LOAD postgres", "LOAD httpfs"} {
			if _, err = db.ExecContext(ctx, stmt); err != nil {
				t.Fatal("extension stage failed")
			}
		}
		t.Logf("RUNTIME_PHASE %+v", sampleNativeRuntime(t, "extensions_loaded"))
	}
	var sum int64
	if err = db.QueryRowContext(ctx, "SELECT sum(i) FROM range(10000) t(i)").Scan(&sum); err != nil || sum != 49995000 {
		t.Fatal("exact sum failed", err)
	}
	t.Logf("RUNTIME_PHASE %+v", sampleNativeRuntime(t, "query_completed"))
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("RUNTIME_PHASE %+v", sampleNativeRuntime(t, "engine_closed"))
}

// Phase events precede each layer so a stalled run still has useful evidence.
// The independent host runner owns the outer timeout; a VM-local Go timer alone
// did not stop the previously observed kernel stall.
func TestRuntimeProbe(t *testing.T) {
	if os.Getenv("ARCHITECTURE_RUNTIME_PROBE") != "1" || runtime.GOOS != "linux" {
		t.Skip("explicit Linux runtime reduction only")
	}
	mode, workers, cycles, threads, err := runtimeProbeConfig()
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"cpu.max", "cpu.stat", "memory.current", "memory.peak", "memory.events", "pids.current"} {
		b, err := os.ReadFile("/sys/fs/cgroup/" + name)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("RUNTIME_CGROUP name=%s value=%q", name, strings.TrimSpace(string(b)))
	}
	t.Logf("RUNTIME_BEGIN mode=%s workers=%d cycles=%d threads=%d go_max_procs=%d", mode, workers, cycles, threads, runtime.GOMAXPROCS(0))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for cycle := 0; cycle < cycles; cycle++ {
		t.Logf("RUNTIME_CYCLE_BEGIN cycle=%d", cycle)
		var wg sync.WaitGroup
		barrier := make(chan struct{})
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-barrier
				cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRuntimeProbeChild$", "-test.v", "-test.timeout=15s")
				cmd.Env = append(os.Environ(), "PROBE_RUNTIME_CHILD=1")
				// Stream phase evidence immediately, rather than waiting for child
				// exit. The host runner independently bounds the combined log.
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				if err := cmd.Run(); err != nil {
					t.Errorf("cycle=%d worker=%d failed: %v", cycle, i, err)
				}
			}(i)
		}
		close(barrier)
		wg.Wait()
		if t.Failed() {
			return
		}
		t.Logf("RUNTIME_CYCLE_END cycle=%d %+v", cycle, sampleNativeRuntime(t, "parent_after_cycle"))
	}
	t.Log("RUNTIME_PROBE_COMPLETE")
}

func TestRuntimeProbeBounds(t *testing.T) {
	t.Setenv("PROBE_RUNTIME_MODE", "engine")
	t.Setenv("PROBE_RUNTIME_WORKERS", "4")
	t.Setenv("PROBE_RUNTIME_CYCLES", "2")
	t.Setenv("PROBE_RUNTIME_THREADS", "1")
	if _, _, _, _, err := runtimeProbeConfig(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PROBE_RUNTIME_WORKERS", "5")
	if _, _, _, _, err := runtimeProbeConfig(); err == nil {
		t.Fatal("unbounded worker profile accepted")
	}
}
