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

func TestProcessPayloadBackpressureRecovery(t *testing.T) {
	binary := os.Getenv("TEST_APP_BINARY")
	if binary == "" {
		t.Skip("Compose supplies the application binary")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	dir := t.TempDir()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	env := append(os.Environ(), fmt.Sprintf("APP_PORT=%d", port), "CATALOG_PATH="+filepath.Join(dir, "catalog.duckdb"), "OBJECT_STORE_ENDPOINT=", "EXPORT_DESTINATION="+filepath.Join(dir, "batches"), "QUERY_READ_MODE=parquet", "PLANNER_PROVIDER=disabled", "OPTIMIZER_ENABLED=false", "MAINTENANCE_ENABLED=false", "WRITE_FLUSH_MAX_AGE=50ms", "LOCAL_PAYLOAD_MAX_BYTES=2")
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
	start := func(eviction bool) {
		t.Helper()
		cmd = exec.Command(binary)
		cmd.Env = append(append([]string(nil), env...), fmt.Sprintf("PAYLOAD_EVICTION_ENABLED=%t", eviction))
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
		t.Fatal("app did not become ready")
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
		t.Fatal("worker did not reach expected payload budget state")
	}
	start(false)
	first := `{"tenant_id":"budget","record_id":"first","data":{},"idempotency_key":"first"}`
	second := `{"tenant_id":"budget","record_id":"second","data":0,"idempotency_key":"retry-after-pressure"}`
	call("PUT", "/v1/records", first, 201)
	wait(func(st map[string]any) bool { return st["published_batches"] == float64(1) })
	st := call("GET", "/v1/storage/status", "", 200)["payload_budget"].(map[string]any)
	if st["used_bytes"] != float64(2) || st["at_capacity"] != true {
		t.Fatal(st)
	}
	blocked := call("PUT", "/v1/records", second, 429)
	if blocked["error"].(map[string]any)["code"] != "storage_backpressure" {
		t.Fatal(blocked)
	}
	call("PUT", "/v1/records", first, 201) // Retry succeeds at capacity.
	stop()
	start(true)
	wait(func(st map[string]any) bool {
		return st["payload_budget"].(map[string]any)["used_bytes"] == float64(0) && st["payload_residency"].(map[string]any)["archived_heads"] == float64(1)
	})
	call("POST", "/v1/records/get", `{"tenant_id":"budget","record_id":"first"}`, 200)
	call("PUT", "/v1/records", second, 201) // Rejected request left no retry ledger entry.
	count := call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"budget","aggregate":{"op":"record_count"}}`, 200)
	if count["count"] != float64(2) {
		t.Fatal(count)
	}
}
