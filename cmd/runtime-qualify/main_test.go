package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Fake Docker is a host subprocess, so deadline tests exercise the actual CLI
// supervision boundary without starting any container or native engine.
func TestMain(m *testing.M) {
	if mode := os.Getenv("RUNTIME_QUALIFY_FAKE_DOCKER"); mode != "" {
		args := os.Args[1:]
		if len(args) < 3 || args[0] != "--context" {
			os.Exit(2)
		}
		switch args[2] {
		case "info":
			fmt.Println(`{"ID":"test-daemon","KernelVersion":"test-linux","ServerVersion":"test"}`)
		case "image":
			fmt.Println("sha256:" + strings.Repeat("a", 64))
		case "run":
			if mode == "timeout" {
				time.Sleep(time.Minute)
			}
			if mode != "missing-marker" {
				fmt.Println("RUNTIME_PROBE_COMPLETE")
			}
		case "inspect":
			fmt.Println(mode != "wrong-label")
		case "rm":
			if err := os.WriteFile(os.Getenv("RUNTIME_QUALIFY_REMOVED"), []byte("removed"), 0600); err != nil {
				os.Exit(2)
			}
		default:
			os.Exit(2)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func validProfile() profile {
	return profile{Context: "test", Mode: "process", Image: "test", Workers: 1, Cycles: 1, Threads: 2, GoMaxProcs: 4, Timeout: 10 * time.Second}
}

func TestProfileAndRuntimeGates(t *testing.T) {
	p := validProfile()
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*profile){
		func(p *profile) { p.Context = "" },
		func(p *profile) { p.Image = "--other" },
		func(p *profile) { p.Workers = 5 },
		func(p *profile) { p.Threads = 3 },
		func(p *profile) { p.Cycles = 101 },
		func(p *profile) { p.GoMaxProcs = 5 },
		func(p *profile) { p.Timeout = 11 * time.Minute },
		func(p *profile) { p.Mode = "guarded" },
	} {
		bad := p
		change(&bad)
		if bad.validate() == nil {
			t.Fatalf("accepted invalid profile: %+v", bad)
		}
	}
	r := runtimeInfo{ID: "test", KernelVersion: "6.10.14-linuxkit"}
	if err := runtimeGate(p, r); err != nil {
		t.Fatal("process-only baseline rejected", err)
	}
	p.Mode, p.Disposable = "engine", true
	if runtimeGate(p, r) == nil {
		t.Fatal("known-stalling kernel accepted")
	}
	r.KernelVersion = "another-linux"
	if err := runtimeGate(p, r); err != nil {
		t.Fatal(err)
	}
	p.Disposable = false
	if runtimeGate(p, r) == nil || runtimeGate(p, runtimeInfo{}) == nil {
		t.Fatal("unsafe or unidentified native runtime accepted")
	}
	for _, mode := range []string{"core", "faults", "guarded"} {
		p := validProfile()
		p.Mode = mode
		if p.validate() == nil {
			t.Fatal("suite accepted variable worker profile", mode)
		}
		p.Workers = 4
		if err := p.validate(); err != nil {
			t.Fatal(err)
		}
		if runtimeGate(p, r) == nil || !strings.HasPrefix(p.completionMarker(), "--- PASS:") {
			t.Fatal("suite bypassed native gate or completion evidence", mode)
		}
	}
	for _, mode := range []string{"sustained", "sustained-smoke", "sustained-compaction"} {
		p := validProfile()
		p.Mode = mode
		p.Workers = 4
		if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SUSTAINED_COMPLETE" {
			t.Fatal("sustained profile bypassed gate")
		}
	}
	for _, mode := range []string{"scale", "scale-smoke", "scale-live"} {
		p := validProfile()
		p.Mode, p.Workers = mode, 4
		if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SCALE_COMPLETE" {
			t.Fatal("scale profile bypassed native runtime gate")
		}
	}
	p = validProfile()
	p.Mode, p.Workers = "scale-concurrent", 4
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "CARDINAL_COMPLETE" {
		t.Fatal("concurrent scale profile bypassed native gate")
	}
	p = validProfile()
	p.Mode, p.Workers = "scale-capacity", 4
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "CAPACITY_COMPLETE" {
		t.Fatal("fixed capacity profile bypassed native gate")
	}
	p = validProfile()
	p.Mode, p.Workers = "scale-selective", 4
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SELECTIVE_COMPLETE" {
		t.Fatal("selective profile bypassed native gate")
	}
	p.Mode = "scale-selective-mixed"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SELECTIVE_MIXED_COMPLETE" {
		t.Fatal("mixed selective profile bypassed native gate")
	}
	p.Mode = "scale-selective-routing"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SELECTIVE_ROUTING_COMPLETE" {
		t.Fatal("routing profile bypassed native gate")
	}
	p.Mode = "scale-locator"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "LOCATOR_COMPLETE" {
		t.Fatal("locator profile bypassed native gate")
	}
	p.Mode = "scale-locator-mixed"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "LOCATED_MIXED_COMPLETE" {
		t.Fatal("located mixed profile bypassed native gate")
	}
	p.Mode = "scale-index-ranges"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "INDEX_RANGES_COMPLETE" {
		t.Fatal("range layout profile bypassed native gate")
	}
	p.Mode = "scale-index-skew"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "INDEX_SKEW_COMPLETE" {
		t.Fatal("skew profile bypassed native gate")
	}
	p.Mode = "scale-index-fresh"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "INDEX_SKEW_COMPLETE" {
		t.Fatal("fresh scatter profile bypassed native gate")
	}
	p.Mode = "scale-batch-curve"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "BATCH_CURVE_COMPLETE" {
		t.Fatal("batch curve profile bypassed native gate")
	}
	p.Mode = "scale-append-overlay"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "APPEND_OVERLAY_COMPLETE" {
		t.Fatal("append overlay profile bypassed native gate")
	}
	p.Mode = "segment-rebase"
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "SEGMENT_REBASE_COMPLETE" {
		t.Fatal("segment lifecycle bypassed native gate")
	}
	for _, mode := range []string{"segment-load", "segment-load-control", "segment-growth", "segment-gc", "segment-scan", "segment-prune"} {
		p.Mode = mode
		if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() == "" {
			t.Fatal("segment qualification bypassed native gate", mode)
		}
	}
	p = validProfile()
	p.Mode, p.Workers = "churn", 4
	if p.validate() != nil || runtimeGate(p, r) == nil || p.completionMarker() != "PUBLICATION_CHURN_COMPLETE" {
		t.Fatal("churn reduction bypassed native gate")
	}
}

func TestCappedLogConcurrent(t *testing.T) {
	w := &cappedLog{limit: 1024}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if n, err := w.Write([]byte(strings.Repeat("x", 512))); n != 512 || err != nil {
				t.Error("write contract", n, err)
			}
		}()
	}
	wg.Wait()
	if w.b.Len() != 1024 || !w.truncated {
		t.Fatal("log not bounded")
	}
}

func TestHostRunner(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix executable fixture")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Symlink(exe, filepath.Join(dir, "docker")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	// Avoid the race runtime's default one-second exit delay in each fake CLI.
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	for _, mode := range []string{"success", "missing-marker", "wrong-label", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("RUNTIME_QUALIFY_FAKE_DOCKER", mode)
			removed := filepath.Join(t.TempDir(), "removed")
			t.Setenv("RUNTIME_QUALIFY_REMOVED", removed)
			p := validProfile()
			p.Timeout = time.Second
			r := run(p)
			if (r.Status == "passed") != (mode == "success") {
				t.Fatalf("unexpected status: %+v", r)
			}
			if r.TimedOut != (mode == "timeout") || r.ElapsedMS > 10000 {
				t.Fatalf("host watchdog failed: %+v", r)
			}
			_, err := os.Stat(removed)
			if (err == nil) != (mode != "wrong-label") {
				t.Fatalf("cleanup ownership check failed: %+v", r)
			}
		})
	}
}
