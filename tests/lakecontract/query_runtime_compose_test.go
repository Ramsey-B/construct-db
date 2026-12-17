package lakecontract

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Run from the host against the already-started isolated lake Compose backend.
// The image must contain the current test binary. No Docker socket is mounted
// into workers. Exact created IDs are used for faults; containers/data are kept.
func TestLakeQueryRuntimeCompose(t *testing.T) {
	if os.Getenv("LAKE_RUNTIME_COMPOSE") != "1" {
		t.Skip("explicit host Docker qualification")
	}
	dockerContext := os.Getenv("LAKE_RUNTIME_DOCKER_CONTEXT")
	if dockerContext == "" {
		t.Fatal("explicit Docker context required")
	}
	fixture := fmt.Sprintf("runtime_%d", time.Now().UnixNano())
	t.Log("retained fixture", fixture)
	command := func(args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"--context", dockerContext}, args...)...)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	docker := func(args ...string) string {
		t.Helper()
		out, err := command(args...)
		if err != nil {
			t.Fatalf("docker %v: %v\n%s", args, err, out)
		}
		return out
	}
	created := []string{}
	t.Cleanup(func() {
		for _, id := range created {
			out, err := command("stop", "--time", "15", id)
			if err != nil {
				t.Errorf("stop task container %s: %v %s", id, err, out)
			}
			logs, e := command("logs", id)
			t.Logf("retained container %s logs (error=%v):\n%s", id, e, logs)
		}
	})
	start := func(mode string, extra ...string) string {
		t.Helper()
		name := fmt.Sprintf("lake-%s-%s-%d", fixture, mode, len(created))
		args := []string{"compose", "-f", "compose.yaml", "-f", "compose.query-runtime.yaml", "--profile", "query-runtime", "run", "--no-deps", "-d", "--name", name,
			"-e", "LAKE_RUNTIME_FIXTURE=" + fixture, "-e", "LAKE_RUNTIME_MODE=" + mode}
		args = append(args, extra...)
		args = append(args, "query-runtime")
		out := docker(args...)
		// Compose may print volume creation notices before the container ID.
		lines := strings.Split(out, "\n")
		id := strings.TrimSpace(lines[len(lines)-1])
		if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(id) {
			t.Fatal("unexpected container identity", out)
		}
		created = append(created, id)
		return id
	}
	waitLog := func(id, marker string) {
		t.Helper()
		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			logs := docker("logs", id)
			if strings.Contains(logs, marker) {
				return
			}
			if docker("inspect", "--format", "{{.State.Running}}", id) != "true" {
				t.Fatalf("exited before %s: %s", marker, logs)
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("missing %s: %s", marker, docker("logs", id))
	}
	finish := func(id string) {
		t.Helper()
		if exit := docker("wait", id); exit != "0" {
			t.Fatalf("container exited %s: %s", exit, docker("logs", id))
		}
	}
	check := func(n int) {
		t.Helper()
		id := start("check", "-e", fmt.Sprintf("LAKE_RUNTIME_EXPECTED=%d", n))
		finish(id)
		waitLog(id, fmt.Sprintf("RUNTIME_COUNTS %d %d %d", n, n, n))
	}
	seed := start("seed")
	finish(seed)
	first := start("serve")
	waitLog(first, "QUERY_CHILD_ENGINE_OPEN")
	waitLog(first, "RUNTIME_CAPACITY_REFUSED")
	observer := start("recover")
	waitLog(observer, "RUNTIME_BUSY")
	check(1)
	missing := start("missing")
	finish(missing)
	waitLog(missing, "RUNTIME_MISSING_REFUSED")
	check(1)
	docker("stop", "--time", "15", observer)
	waitLog(observer, "RUNTIME_DRAINED")
	finish(observer)
	docker("kill", "--signal", "KILL", first)
	if exit := docker("wait", first); exit != "137" {
		t.Fatal("expected killed container, got", exit)
	}
	check(1) // Death alone does not sweep metadata without a recovery runtime.
	replacement := start("recover")
	waitLog(replacement, "RUNTIME_RETIRED")
	check(0)
	exact := start("exact")
	finish(exact)
	waitLog(exact, "RUNTIME_EXACT")
	check(0)
	graceful := start("serve")
	waitLog(graceful, "QUERY_CHILD_ENGINE_OPEN")
	docker("stop", "--time", "15", graceful)
	waitLog(graceful, "RUNTIME_DRAINED")
	finish(graceful)
	check(0)
	docker("stop", "--time", "15", replacement)
	waitLog(replacement, "RUNTIME_DRAINED")
	finish(replacement)
	t.Logf("RUNTIME_COMPOSE_RESULT fixture=%s shared_volume=true live_protection=true fresh_container_recovery=true exact_replacement=true capacity_refusal=true missing_directory_refusal=true graceful_drain=true physical_deletions=0", fixture)
}
