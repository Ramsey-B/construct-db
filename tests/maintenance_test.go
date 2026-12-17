package tests

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProcessAutomaticMaintenance(t *testing.T) {
	binary := os.Getenv("TEST_APP_BINARY")
	if binary == "" {
		t.Skip("Compose supplies the application binary")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	dir := t.TempDir()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	env := append(os.Environ(), fmt.Sprintf("APP_PORT=%d", port), "CATALOG_PATH="+filepath.Join(dir, "catalog.duckdb"), "OBJECT_STORE_ENDPOINT=", "EXPORT_DESTINATION="+filepath.Join(dir, "batches"), "WRITE_FLUSH_MAX_AGE=50ms", "MAINTENANCE_ENABLED=true", "COMPACTION_INTERVAL=50ms", "COMPACTION_MIN_BATCHES=2", "COMPACTION_MAX_INPUT_BATCHES=32", "COMPACTION_MAX_INPUT_ROWS=1000", "COMPACTION_MAX_INPUT_BYTES=67108864", "RECORD_HISTORY_RETENTION=0")
	env = append(env, "QUERY_READ_MODE=parquet", "PLANNER_PROVIDER=disabled")
	client := http.Client{Timeout: 5 * time.Second}
	var cmd *exec.Cmd
	stop := func() {
		if cmd != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			cmd = nil
		}
	}
	t.Cleanup(stop)
	start := func() {
		t.Helper()
		cmd = exec.Command(binary)
		cmd.Env = env
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := client.Get(base + "/readyz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					return
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("application failed to start")
	}
	call := func(method, path, body string, code int) map[string]any {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != code {
			t.Fatalf("%s %d %s", path, resp.StatusCode, raw)
		}
		var out map[string]any
		if err = json.Unmarshal(raw, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	wait := func(condition func(map[string]any) bool) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if condition(call("GET", "/v1/storage/status", "", 200)) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("automatic worker did not reach expected state")
	}
	start()
	original := `{"tenant_id":"automatic","record_id":"r","idempotency_key":"first","data":{"value":1}}`
	call("PUT", "/v1/records", original, 201)
	wait(func(st map[string]any) bool { return st["published_batches"] == float64(1) })
	call("PUT", "/v1/records", `{"tenant_id":"automatic","record_id":"r","data":{"value":2}}`, 200)
	wait(func(st map[string]any) bool {
		m := st["maintenance"].(map[string]any)
		return m["expired_revisions"] == float64(1) && m["pending_jobs"] == float64(0) && m["deleted_objects"].(float64) >= 3
	})
	stop()
	start()
	call("PUT", "/v1/records", original, 201) // replay of an expired revision is still idempotent
	r := call("POST", "/v1/records/get", `{"tenant_id":"automatic","record_id":"r"}`, 200)
	if r["revision"] != float64(2) {
		t.Fatal("retention/restart lost current head or retry protection")
	}
	count := call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"automatic","aggregate":{"op":"record_count"}}`, 200)
	if count["count"] != float64(1) {
		t.Fatal(count)
	}
}
