package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

type nativeRuntimeSample struct {
	Stage      string `json:"stage"`
	GoMaxProcs int    `json:"go_max_procs"`
	GoRoutines int    `json:"go_routines"`
	Threads    int    `json:"os_threads"`
	FDs        int    `json:"open_fds"`
	RSSKiB     int    `json:"rss_kib"`
	PeakRSSKiB int    `json:"peak_rss_kib"`
}

func sampleNativeRuntime(t *testing.T, stage string) nativeRuntimeSample {
	t.Helper()
	s := nativeRuntimeSample{Stage: stage, GoMaxProcs: runtime.GOMAXPROCS(0), GoRoutines: runtime.NumGoroutine()}
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		var target *int
		switch fields[0] {
		case "Threads:":
			target = &s.Threads
		case "VmRSS:":
			target = &s.RSSKiB
		case "VmHWM:":
			target = &s.PeakRSSKiB
		default:
			continue
		}
		*target, err = strconv.Atoi(fields[1])
		if err != nil {
			t.Fatal(err)
		}
	}
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	s.FDs = len(fds)
	if s.Threads < 1 || s.RSSKiB < 1 {
		t.Fatal("missing native runtime measurements", s)
	}
	return s
}

// Bounded open/query/close qualification, not a replay of the VM-stalling fault
// sequence. It measures process state without dumping environment or credentials.
func TestAuthorityLakeRuntimeLifecycle(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || runtime.GOOS != "linux" {
		t.Skip("isolated Linux architecture Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if runtime.GOMAXPROCS(0) != 4 {
		t.Fatal("qualification requires explicit GOMAXPROCS=4")
	}
	cpuMax, err := os.ReadFile("/sys/fs/cgroup/cpu.max")
	if err != nil {
		t.Fatal(err)
	}
	quota := strings.Fields(string(cpuMax))
	if len(quota) != 2 {
		t.Fatal("invalid cgroup CPU quota")
	}
	q, e1 := strconv.ParseInt(quota[0], 10, 64)
	period, e2 := strconv.ParseInt(quota[1], 10, 64)
	if e1 != nil || e2 != nil || q <= 0 || period <= 0 || q != 4*period {
		t.Fatal("qualification requires four-CPU cgroup quota", string(cpuMax))
	}
	samples := []nativeRuntimeSample{sampleNativeRuntime(t, "before_warmup")}
	open := func() *sql.DB {
		t.Helper()
		db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		var threads int
		var memory string
		if err = db.QueryRowContext(ctx, "SELECT current_setting('threads'),current_setting('memory_limit')").Scan(&threads, &memory); err != nil {
			db.Close()
			t.Fatal(err)
		}
		if threads != 2 || memory != "244.1 MiB" {
			db.Close()
			t.Fatal("native startup limits changed", threads, memory)
		}
		return db
	}
	closeEngine := func(db *sql.DB) {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.PingContext(ctx); err == nil {
			t.Fatal("closed engine remained usable")
		}
	}
	for i := 0; i < 3; i++ {
		closeEngine(open())
	}
	baseline := sampleNativeRuntime(t, "after_warmup")
	samples = append(samples, baseline)
	for i := 0; i < 12; i++ {
		a, b := open(), open()
		var sum int64
		if err = a.QueryRowContext(ctx, "SELECT sum(i) FROM range(10000) t(i)").Scan(&sum); err != nil || sum != 49995000 {
			a.Close()
			b.Close()
			t.Fatal("bounded query oracle", sum, err)
		}
		if i == 0 || i == 11 {
			samples = append(samples, sampleNativeRuntime(t, "two_engines_cycle_"+strconv.Itoa(i+1)))
		}
		closeEngine(a)
		closeEngine(b)
	}
	final := sampleNativeRuntime(t, "after_12_cycles")
	samples = append(samples, final)
	// FD growth is a narrow regression guard. Go may retain OS threads and native
	// allocators may retain memory; their counters are observations, not leak proof.
	if final.FDs > baseline.FDs+2 {
		t.Fatal("file descriptors grew across closed engines", baseline, final)
	}
	encoded, _ := json.Marshal(struct {
		Samples  []nativeRuntimeSample `json:"samples"`
		CPUQuota string                `json:"cpu_max"`
		Cycles   int                   `json:"cycles"`
	}{samples, strings.TrimSpace(string(cpuMax)), 12})
	t.Logf("NATIVE_RUNTIME_RESULT %s", encoded)
}
