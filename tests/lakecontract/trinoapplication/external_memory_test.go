package trinoapplication

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/tests/capacitymetrics"
)

type externalMemoryResult struct {
	Kind, Proof, Strategy string
	Exact, Complete       bool
	Accounting            bool `json:"accounting_complete"`
	Seconds               float64
	Peak                  int64 `json:"memory_peak_bytes"`
	Limit                 int64 `json:"memory_limit_bytes"`
	Spill                 int64 `json:"spill_bytes"`
}

func gradeExternalMemory(rows []externalMemoryResult) error {
	if len(rows) != 2 {
		return fmt.Errorf("expected two exact external-memory arms, got %d", len(rows))
	}
	spilled := false
	for i, kind := range []string{"sum", "groups"} {
		r := rows[i]
		if r.Kind != kind || r.Proof == "" || r.Proof != rows[0].Proof || !r.Exact || !r.Complete || !r.Accounting || r.Seconds <= 0 || r.Seconds >= 20 || r.Limit != 512<<20 || r.Peak <= 0 || r.Peak > r.Limit || r.Spill < 0 || r.Spill > 1<<30 || !strings.HasSuffix(r.Strategy, "_artifact") || strings.Contains(r.Strategy, "raw") {
			return fmt.Errorf("invalid external-memory arm %+v", r)
		}
		spilled = spilled || r.Spill > 0
	}
	if !spilled {
		return fmt.Errorf("no measured spill")
	}
	return nil
}

func TestExternalMemoryGrader(t *testing.T) {
	valid := []externalMemoryResult{{Kind: "sum", Proof: "p", Strategy: "typed_artifact", Exact: true, Complete: true, Accounting: true, Seconds: 1, Peak: 256 << 20, Limit: 512 << 20, Spill: 1}, {Kind: "groups", Proof: "p", Strategy: "typed_artifact", Exact: true, Complete: true, Accounting: true, Seconds: 2, Peak: 256 << 20, Limit: 512 << 20}}
	if err := gradeExternalMemory(valid); err != nil {
		t.Fatal(err)
	}
	for _, damage := range []func([]externalMemoryResult){func(r []externalMemoryResult) { r[0].Spill = 0 }, func(r []externalMemoryResult) { r[1].Exact = false }, func(r []externalMemoryResult) { r[1].Proof = "other" }, func(r []externalMemoryResult) { r[0].Limit = 1 << 30 }, func(r []externalMemoryResult) { r[0].Peak = 1 << 30 }, func(r []externalMemoryResult) { r[1].Seconds = 20 }, func(r []externalMemoryResult) { r[1].Accounting = false }, func(r []externalMemoryResult) { r[1].Strategy = "raw_artifact" }} {
		r := append([]externalMemoryResult(nil), valid...)
		damage(r)
		if gradeExternalMemory(r) == nil {
			t.Fatal("invalid evidence accepted")
		}
	}
	if gradeExternalMemory(valid[:1]) == nil {
		t.Fatal("missing arm accepted")
	}
}

func TestExternalMemoryPrepareScreen(t *testing.T) { runExternalMemoryScreen(t, true, false) }
func TestExternalMemoryResumeScreen(t *testing.T)  { runExternalMemoryScreen(t, true, true) }
func TestExternalMemoryScreen(t *testing.T)        { runExternalMemoryScreen(t, false, false) }

func runExternalMemoryScreen(t *testing.T, prepare, resume bool) {
	t.Helper()
	flag, child, container, limit, timeout := "QUERY_EXTERNAL_MEMORY_TEST", "TestExternalMemoryQuery", "constructdb-external-reader-20261113", "1000000000 536870912 536870912", 160*time.Second
	floor := int64(1536 << 20)
	if prepare {
		flag, child, container, limit, timeout = "QUERY_EXTERNAL_MEMORY_PREPARE", "TestExternalMemoryPrepare", "json-storage-count-stream-test-collections-trino-1", "3000000000 6442450944 6442450944", 910*time.Second
		floor = 2560 << 20
	}
	if resume {
		flag, child, timeout = "QUERY_EXTERNAL_MEMORY_RESUME", "TestExternalMemoryResume", 310*time.Second
		// No raw staging on continuation; preserve the isolated reader reserve.
		floor = 1536 << 20
	}
	if os.Getenv(flag) != "1" {
		t.Skip("explicit frozen external-memory gate")
	}
	if os.Getenv("TRINO_CAPACITY_ACCOUNTING") != "1" || os.Getenv("TRINO_CAPACITY_DOCKER_CONTEXT") != "colima-json-capacity" {
		t.Fatal("fixed local accounting required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+10*time.Second)
	t.Cleanup(cancel) // Finish accounting first, while this sampling context is live.
	docker := func(args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "/usr/local/bin/docker", append([]string{"--context", "colima-json-capacity"}, args...)...)
	}
	b, err := docker("inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}", container).Output()
	if err != nil || strings.TrimSpace(string(b)) != limit {
		t.Fatal("wrong process envelope", string(b), err)
	}
	b, err = docker("exec", container, "df", "-Pk", "/tmp").Output()
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	columns := strings.Fields(lines[len(lines)-1])
	if len(columns) < 4 {
		t.Fatal("invalid disk accounting")
	}
	kib, err := strconv.ParseInt(columns[3], 10, 64)
	if err != nil || kib*1024 < floor {
		t.Fatal("insufficient disk reserve", kib, err)
	}
	t.Logf("external_memory_preflight container=%s free_bytes=%d required_bytes=%d", container, kib*1024, floor)
	stopClock := observePreparedCostClock(t)
	defer stopClock()
	window := timeout
	if window > 15*time.Minute {
		window = 15 * time.Minute
	}
	if prepare {
		capacitymetrics.ObserveFor(t, window)
	} else {
		// Account the actual standalone reader and every shared lake service.
		// Do not restart an obsolete application binary merely to satisfy an
		// old Compose-label inventory, or leave reader costs outside the ledger.
		cost, err := capacitymetrics.StartNamed(ctx, "colima-json-capacity", []string{
			container, "json-storage-count-stream-test-control-1", "json-storage-count-stream-test-catalog-1",
			"json-storage-count-stream-test-objects-1", "json-storage-count-stream-test-trino-1",
			"json-storage-count-stream-test-trino-worker-1", "json-storage-count-stream-test-trino-worker-2",
		})
		if err != nil {
			t.Fatal("capacity accounting preflight", err)
		}
		t.Cleanup(func() {
			r := cost.Finish()
			wire, _ := json.Marshal(r)
			t.Logf("external_memory_costs %s", wire)
			if !r.Valid {
				t.Error("invalid capacity accounting", r.Error)
			}
		})
	}
	procs := "1"
	if prepare {
		// The publisher has a three-CPU allocation; the one-CPU setting is
		// specific to the isolated reader, not to JSON/typed preparation.
		procs = "3"
	}
	t.Logf("external_memory_process gomaxprocs=%s preparation=%t", procs, prepare)
	cmd := docker("exec", "-e", flag+"=1", "-e", "GOMAXPROCS="+procs, container, "/tmp/external-memory.test", "-test.run=^"+child+"$", "-test.v", "-test.count=1", "-test.timeout="+timeout.String())
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(pipe)
	scanner.Buffer(make([]byte, 65536), 4<<20)
	var rows []externalMemoryResult
	prepared := false
	for scanner.Scan() {
		line := scanner.Text()
		t.Log(line)
		if i := strings.Index(line, "external_memory_query "); i >= 0 {
			var row externalMemoryResult
			if err := json.Unmarshal([]byte(line[i+len("external_memory_query "):]), &row); err != nil {
				t.Error(err)
			} else {
				rows = append(rows, row)
			}
		}
		if i := strings.Index(line, "external_memory_prepared "); i >= 0 {
			var r struct {
				Records int64
				Proof   string
				Decoded int64 `json:"projected_decoded_bytes"`
			}
			if err := json.Unmarshal([]byte(line[i+len("external_memory_prepared "):]), &r); err != nil || r.Records != 5767168 || r.Proof == "" || r.Decoded <= 512<<20 {
				t.Error("inadequate published fixture", err)
			} else {
				prepared = true
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Error(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Error("qualification stopped", err)
	}
	if !prepare {
		// PID 1 remains alive if the kernel kills only the query process. Fetch
		// cgroup evidence from outside that process even when its deferred report
		// cannot run; do not mistake a missing report for zero memory/CPU.
		for _, name := range []string{"memory.peak", "memory.events", "memory.swap.current", "cpu.stat"} {
			wire, err := docker("exec", container, "cat", "/sys/fs/cgroup/"+name).Output()
			if err != nil {
				t.Error("reader postmortem", name, err)
			}
			t.Logf("external_memory_postmortem %s=%s", name, strings.TrimSpace(string(wire)))
		}
	}
	if prepare {
		if !prepared {
			t.Error("no complete preparation evidence")
		}
	} else if err := gradeExternalMemory(rows); err != nil {
		t.Error(err)
	}
}
