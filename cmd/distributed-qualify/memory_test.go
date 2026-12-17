package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

const memoryFixture = `memory_current 1000000000
memory_peak 1200000000
memory_max 1610612736
event_max 0
event_oom 0
event_oom_kill 0
cgroup_inode 25
start_ticks 300
rss_kib 900000
anonymous_kib 800000
threads 100`

func TestParseMemory(t *testing.T) {
	if _, err := parseMemory([]byte(memoryFixture)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", memoryFixture + "\nthreads 100", strings.ReplaceAll(memoryFixture, "1200000000", "-1"), strings.ReplaceAll(memoryFixture, "1610612736", "max"), strings.ReplaceAll(memoryFixture, "threads 100", "threads")} {
		if _, err := parseMemory([]byte(bad)); err == nil {
			t.Fatal("accepted invalid counters", bad)
		}
	}
}

func TestMemoryMonitorJoinsBeforeFinalSample(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0 // Intentionally non-atomic; -race verifies serialized callbacks.
	periodic := make(chan struct{})
	finish := monitorMemoryWithSampler(ctx, time.Millisecond, func(c context.Context) []memorySample {
		calls++
		if calls == 2 {
			close(periodic)
		}
		return goodMemory(t).Samples[:3]
	})
	select {
	case <-periodic:
	case <-time.After(time.Second):
		finish()
		t.Fatal("periodic sample did not run")
	}
	m := finish()
	if calls < 3 || len(m.Samples) != 3*calls {
		t.Fatal("lost sample", calls, len(m.Samples))
	}
	if err := m.validate(); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryMonitorFinalSampleAfterDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	finish := monitorMemoryWithSampler(ctx, time.Hour, func(c context.Context) []memorySample {
		calls++
		if c.Err() != nil {
			t.Error("final diagnostic inherited expired workload context")
		}
		return goodMemory(t).Samples[:3]
	})
	cancel()
	if err := finish().validate(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("missing final sample", calls)
	}
}

func goodMemory(t *testing.T) memoryEvidence {
	t.Helper()
	m := memoryEvidence{MaxPercent: 95}
	for i := 0; i < 2; i++ {
		for _, name := range memoryContainers {
			v, err := parseMemory([]byte(memoryFixture))
			if err != nil {
				t.Fatal(err)
			}
			m.Samples = append(m.Samples, memorySample{Container: name, Counters: v})
		}
	}
	return m
}

func TestMemoryGate(t *testing.T) {
	if err := goodMemory(t).validate(); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"event_oom", "event_oom_kill", "event_max", "start_ticks", "cgroup_inode", "memory_max", "memory_peak"} {
		m := goodMemory(t)
		if key == "memory_peak" {
			m.Samples[3].Counters[key] = 1540000000
		} else {
			m.Samples[3].Counters[key]++
		}
		if err := m.validate(); err == nil {
			t.Fatal("accepted", key)
		}
	}
	m := goodMemory(t)
	m.Samples[3].Error = "container stopped"
	if m.validate() == nil {
		t.Fatal("accepted failed sample")
	}
	m = goodMemory(t)
	m.Samples = m.Samples[:3]
	if m.validate() == nil {
		t.Fatal("accepted incomplete interval")
	}
}
