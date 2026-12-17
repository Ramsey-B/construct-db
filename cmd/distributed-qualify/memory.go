package main

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Lightweight procfs/cgroup reads only: never launch a second JVM during load.
// memory.peak is the kernel's lifetime peak for this container, not a sampled
// peak. Repeated runs deliberately retain it and refuse to hide earlier pressure.
const memoryReadScript = `set -eu
for key in current peak max; do
  read value < /sys/fs/cgroup/memory.$key
  echo "memory_$key $value"
done
while read key value; do echo "event_$key $value"; done < /sys/fs/cgroup/memory.events
stat -c 'cgroup_inode %i' /sys/fs/cgroup
for proc in /proc/[0-9]*; do
  if read name < "$proc/comm" 2>/dev/null && [ "$name" = trino-server-co ]; then
    awk '{print "start_ticks",$22}' "$proc/stat"
    awk '/^VmRSS:/ {print "rss_kib",$2} /^RssAnon:/ {print "anonymous_kib",$2} /^Threads:/ {print "threads",$2}' "$proc/status"
    exit 0
  fi
done
exit 1`

var memoryContainers = []string{
	"json-storage-distributed-coordinator-1",
	"json-storage-distributed-worker-1",
	"json-storage-distributed-worker-2",
}

type memorySample struct {
	At        string           `json:"at_utc"`
	Container string           `json:"container"`
	Counters  map[string]int64 `json:"counters,omitempty"`
	Error     string           `json:"error,omitempty"`
}

type memoryEvidence struct {
	IntervalMS int64          `json:"interval_ms"`
	MaxPercent int64          `json:"maximum_lifetime_peak_percent"`
	Samples    []memorySample `json:"samples"`
}

func parseMemory(b []byte) (map[string]int64, error) {
	out := make(map[string]int64)
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("invalid memory counter row")
		}
		n, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid memory counter %s", fields[0])
		}
		if _, exists := out[fields[0]]; exists {
			return nil, fmt.Errorf("duplicate memory counter %s", fields[0])
		}
		out[fields[0]] = n
	}
	for _, key := range []string{"memory_current", "memory_peak", "memory_max", "event_max", "event_oom", "event_oom_kill", "cgroup_inode", "start_ticks", "rss_kib", "anonymous_kib", "threads"} {
		if _, ok := out[key]; !ok {
			return nil, fmt.Errorf("missing memory counter %s", key)
		}
	}
	return out, nil
}

func sampleMemory(ctx context.Context) []memorySample {
	samples := make([]memorySample, 0, len(memoryContainers))
	for _, name := range memoryContainers {
		at := time.Now().UTC().Format(time.RFC3339Nano)
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		b, err := exec.CommandContext(c, "docker", "--context", "colima-json-qualification", "exec", name, "sh", "-c", memoryReadScript).Output()
		cancel()
		s := memorySample{At: at, Container: name}
		if err == nil {
			s.Counters, err = parseMemory(b)
		}
		if err != nil {
			s.Error = err.Error()
		}
		samples = append(samples, s)
	}
	return samples
}

func (m memoryEvidence) validate() error {
	first := make(map[string]map[string]int64)
	counts := make(map[string]int)
	for _, s := range m.Samples {
		if s.Error != "" {
			return fmt.Errorf("memory evidence unavailable for %s: %s", s.Container, s.Error)
		}
		v := s.Counters
		if v["memory_max"] != 1536<<20 || v["memory_peak"] <= 0 || v["memory_current"] <= 0 || v["start_ticks"] <= 0 || v["cgroup_inode"] <= 0 || v["threads"] <= 0 {
			return fmt.Errorf("invalid memory envelope for %s", s.Container)
		}
		if v["event_oom"] != 0 || v["event_oom_kill"] != 0 || v["event_max"] != 0 || v["memory_peak"] > v["memory_max"]*m.MaxPercent/100 {
			return fmt.Errorf("memory headroom gate failed for %s", s.Container)
		}
		if old, ok := first[s.Container]; ok {
			if old["start_ticks"] != v["start_ticks"] || old["cgroup_inode"] != v["cgroup_inode"] {
				return fmt.Errorf("engine restarted during memory interval: %s", s.Container)
			}
		} else {
			first[s.Container] = v
		}
		counts[s.Container]++
	}
	for _, name := range memoryContainers {
		if counts[name] < 2 {
			return fmt.Errorf("incomplete memory interval for %s", name)
		}
	}
	return nil
}

// The gate does not interrupt a mutation on pressure or retry any failed SQL.
// It rejects the completed measurement; durable publication owns write safety.
func monitorMemory(ctx context.Context) func() memoryEvidence {
	return monitorMemoryWithSampler(ctx, 5*time.Second, sampleMemory)
}

func monitorMemoryWithSampler(ctx context.Context, interval time.Duration, sample func(context.Context) []memorySample) func() memoryEvidence {
	m := memoryEvidence{IntervalMS: interval.Milliseconds(), MaxPercent: 95, Samples: sample(ctx)}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.Samples = append(m.Samples, sample(ctx)...)
			}
		}
	}()
	return func() memoryEvidence {
		close(stop)
		<-done
		// Still capture engine failures if the workload deadline expired.
		final, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		m.Samples = append(m.Samples, sample(final)...)
		return m
	}
}
