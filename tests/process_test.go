package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Exercises the actual application worker, not Store.Flush invoked by a test.
func TestProcessAutoFlushAndRestart(t *testing.T) {
	testProcessAutoFlushAndRestart(t, false)
}

func TestProcessCatalogActivationAndRestart(t *testing.T) {
	testProcessAutoFlushAndRestart(t, true)
}

func testProcessAutoFlushAndRestart(t *testing.T, activate bool) {
	binary := os.Getenv("TEST_APP_BINARY")
	if binary == "" {
		t.Skip("run in Compose to test the app process and automatic MinIO flushing")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	catalogPath := filepath.Join(t.TempDir(), "process.duckdb")
	env := append(os.Environ(),
		"PLANNER_PROVIDER=disabled",
		"QUERY_READ_MODE=parquet",
		"OPTIMIZER_ENABLED=true", "OPTIMIZER_INTERVAL=50ms", "OPTIMIZER_MIN_AGE=0", "OPTIMIZER_MIN_QUERIES=3",
		fmt.Sprintf("APP_PORT=%d", port),
		"CATALOG_PATH="+catalogPath,
		"CATALOG_REBUILD_ON_START=false",
		"OBJECT_STORE_ENDPOINT="+os.Getenv("TEST_S3_ENDPOINT"),
		"OBJECT_STORE_BUCKET="+os.Getenv("TEST_S3_BUCKET"),
		"OBJECT_STORE_ACCESS_KEY="+os.Getenv("TEST_S3_ACCESS_KEY"),
		"OBJECT_STORE_SECRET_KEY="+os.Getenv("TEST_S3_SECRET_KEY"),
		"WRITE_FLUSH_MAX_AGE=100ms",
		"PAYLOAD_EVICTION_ENABLED=true",
		"LOCAL_DISK_MIN_FREE_BYTES=536870912",
	)
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := &http.Client{Timeout: 5 * time.Second}
	var process *exec.Cmd
	stop := func() {
		if process != nil {
			_ = process.Process.Kill()
			_ = process.Wait()
			process = nil
		}
	}
	t.Cleanup(stop)
	start := func() {
		t.Helper()
		process = exec.Command(binary)
		process.Env = env
		process.Stdout = os.Stdout
		process.Stderr = os.Stderr
		if err := process.Start(); err != nil {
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
	call := func(method, path, body string, expected int) map[string]any {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != expected {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, b)
		}
		var out map[string]any
		if err = json.Unmarshal(b, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	start()
	disabledPlanner := call("POST", "/v1/queries/plan", `{"tenant_id":"process-test","question":"How many records?"}`, 503)
	if disabledPlanner["error"].(map[string]any)["code"] != "planner_unavailable" {
		t.Fatal(disabledPlanner)
	}
	body := `{"tenant_id":"process-test","record_id":"r","idempotency_key":"request-1","data":{"score":0.123456789123456781,"platform":"Linux","groups":[{"name":"Finance","role":"User","amount":0.123456789123456781},{"name":"Other","role":"Admin","amount":0.123456789123456782}]}}`
	call("PUT", "/v1/records", body, 201)
	deadline := time.Now().Add(15 * time.Second)
	published := false
	for time.Now().Before(deadline) {
		status := call("GET", "/v1/storage/status", "", 200)
		disk := status["disk"].(map[string]any)
		if disk["enabled"] != true || disk["available_bytes"] == nil || disk["database_allocated_bytes"] == nil {
			t.Fatal("missing physical disk diagnostics", disk)
		}
		residency := status["payload_residency"].(map[string]any)
		if status["pending_revisions"] == float64(0) && status["published_batches"].(float64) > 0 && residency["archived_heads"] == float64(1) && residency["archived_revisions"] == float64(1) {
			published = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !published {
		t.Fatal("automatic worker never published and evicted the MinIO-backed payload")
	}
	stop()
	if activate {
		env = append(env, "CATALOG_REBUILD_ON_START=true")
	}
	start()
	if activate {
		var selector struct {
			Generation string `json:"generation"`
		}
		b, err := os.ReadFile(filepath.Join(catalogPath+".generations", "CURRENT"))
		if err != nil || json.Unmarshal(b, &selector) != nil || selector.Generation == "" || selector.Generation == "legacy" {
			t.Fatal("app did not activate a candidate", err)
		}
		// Later restarts must retain the selected generation without rebuilding.
		env = append(env, "CATALOG_REBUILD_ON_START=false")
	}
	residency := call("GET", "/v1/storage/status", "", 200)["payload_residency"].(map[string]any)
	if residency["archived_heads"] != float64(1) || residency["resident_revision_bytes"] != float64(0) {
		t.Fatal("cold residency did not survive process kill/restart", residency)
	}
	record := call("POST", "/v1/records/get", `{"tenant_id":"process-test","record_id":"r"}`, 200)
	if record["revision"] != float64(1) {
		t.Fatal(record)
	}
	retry := call("PUT", "/v1/records", body, 201)
	if retry["revision"] != float64(1) {
		t.Fatal("restart lost idempotency result")
	}
	catalog := call("POST", "/v1/catalog/fields/search", `{"tenant_id":"process-test","query":"groups role","limit":1}`, 200)
	if catalog["retrieval_version"] != "lexical-bm25-v1" || len(catalog["matches"].([]any)) != 1 {
		t.Fatal("lexical retrieval did not survive restart", catalog)
	}
	if len(catalog["fields"].([]any)) < 3 {
		t.Fatal("catalog did not survive restart")
	}
	var arrayID, roleID string
	for _, card := range catalog["fields"].([]any) {
		field := card.(map[string]any)
		if field["path"] == `$["groups"][*]["role"]` {
			roleID = field["field_id"].(string)
			arrayID = field["parent_array_field_id"].(string)
		}
	}
	grouped := call("POST", "/v1/queries/execute", fmt.Sprintf(`{"plan_version":1,"tenant_id":"process-test","aggregate":{"op":"group_array_elements","array_field_id":%q,"group_field_id":%q}}`, arrayID, roleID), 200)
	if len(grouped["groups"].([]any)) != 2 {
		t.Fatal("group query did not survive restart")
	}
	amounts := call("POST", "/v1/catalog/fields/search", `{"tenant_id":"process-test","query":"amount"}`, 200)
	var amountID string
	for _, card := range amounts["fields"].([]any) {
		f := card.(map[string]any)
		if f["path"] == `$["groups"][*]["amount"]` {
			amountID = f["field_id"].(string)
		}
	}
	for _, role := range []string{"Admin", "User"} {
		p := fmt.Sprintf(`{"plan_version":1,"tenant_id":"process-test","aggregate":{"op":"element_count","array_field_id":%q,"where":{"and":[{"field_id":%q,"op":"eq","value":0.123456789123456782},{"field_id":%q,"op":"eq","value":%q}]}}}`, arrayID, amountID, roleID, role)
		result := call("POST", "/v1/queries/execute", p, 200)
		want := float64(0)
		if role == "Admin" {
			want = 1
		}
		if result["count"] != want || result["parquet_files"] != float64(1) {
			t.Fatal("zipped numeric array lost precision or correlation after restart", result)
		}
	}
	count := call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"process-test","aggregate":{"op":"record_count"}}`, 200)
	if count["count"] != float64(1) {
		t.Fatal(count)
	}
	if count["execution_route"] != "duckdb-parquet-overlay" || count["parquet_files"] != float64(1) {
		t.Fatal("restart did not query the published archive", count)
	}
	platform := call("POST", "/v1/catalog/fields/search", `{"tenant_id":"process-test","query":"platform"}`, 200)
	var platformID string
	for _, card := range platform["fields"].([]any) {
		f := card.(map[string]any)
		if f["path"] == `$["platform"]` {
			platformID = f["field_id"].(string)
		}
	}
	indexedPlan := fmt.Sprintf(`{"plan_version":1,"tenant_id":"process-test","where":{"field_id":%q,"op":"eq","value":"Windows"},"aggregate":{"op":"record_count"}}`, platformID)
	for i := 0; i < 3; i++ {
		call("POST", "/v1/queries/execute", indexedPlan, 200)
	}
	deadline = time.Now().Add(15 * time.Second)
	indexed := false
	for time.Now().Before(deadline) {
		st := call("GET", "/v1/storage/status", "", 200)
		if st["optimizer"].(map[string]any)["usable_summaries"].(float64) > 0 {
			indexed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !indexed {
		t.Fatal("background optimizer never built a summary")
	}
	stop()
	start()
	pruned := call("POST", "/v1/queries/execute", indexedPlan, 200)
	if pruned["count"] != float64(0) || pruned["parquet_files_pruned"] != float64(1) || pruned["parquet_files"] != float64(0) {
		t.Fatal("automatic index didn't survive restart", pruned)
	}
	arrayPlan := fmt.Sprintf(`{"plan_version":1,"tenant_id":"process-test","where":{"array_any":{"array_field_id":%q,"where":{"field_id":%q,"op":"eq","value":"Superuser"}}},"aggregate":{"op":"record_count"}}`, arrayID, roleID)
	for i := 0; i < 3; i++ {
		call("POST", "/v1/queries/execute", arrayPlan, 200)
	}
	deadline = time.Now().Add(15 * time.Second)
	indexed = false
	for time.Now().Before(deadline) {
		st := call("GET", "/v1/storage/status", "", 200)
		if st["optimizer"].(map[string]any)["usable_summaries"].(float64) >= 2 {
			indexed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !indexed {
		t.Fatal("automatic array summary was not built")
	}
	stop()
	start()
	pruned = call("POST", "/v1/queries/execute", arrayPlan, 200)
	if pruned["count"] != float64(0) || pruned["parquet_files_pruned"] != float64(1) {
		t.Fatal("array summary didn't survive restart", pruned)
	}
	fields := call("POST", "/v1/catalog/fields/search", `{"tenant_id":"process-test","query":"score"}`, 200)
	var scoreID string
	for _, card := range fields["fields"].([]any) {
		f := card.(map[string]any)
		if f["path"] == `$["score"]` {
			scoreID = f["field_id"].(string)
		}
	}
	numericPlan := fmt.Sprintf(`{"plan_version":1,"tenant_id":"process-test","where":{"field_id":%q,"op":"gte","value":0.123456789123456782},"aggregate":{"op":"record_count"}}`, scoreID)
	for i := 0; i < 3; i++ {
		call("POST", "/v1/queries/execute", numericPlan, 200)
	}
	deadline = time.Now().Add(15 * time.Second)
	indexed = false
	for time.Now().Before(deadline) {
		st := call("GET", "/v1/storage/status", "", 200)
		if st["optimizer"].(map[string]any)["numeric_summaries"].(float64) > 0 {
			indexed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !indexed {
		t.Fatal("automatic numeric bounds were not built")
	}
	stop()
	start()
	pruned = call("POST", "/v1/queries/execute", numericPlan, 200)
	if pruned["count"] != float64(0) || pruned["parquet_files_pruned"] != float64(1) {
		t.Fatal("numeric bounds lost precision or restart durability", pruned)
	}
	status := call("GET", "/v1/storage/status", "", 200)
	if status["scheduler"].(map[string]any)["foreground_admitted"].(float64) == 0 {
		t.Fatal("process did not use foreground admission", status)
	}
	call("POST", "/v1/records/delete", `{"tenant_id":"process-test","record_id":"r","expected_revision":1}`, 200)
	call("POST", "/v1/records/get", `{"tenant_id":"process-test","record_id":"r"}`, 404)
	count = call("POST", "/v1/queries/execute", `{"plan_version":1,"tenant_id":"process-test","aggregate":{"op":"record_count"}}`, 200)
	if count["count"] != float64(0) {
		t.Fatal("query counted a tombstone")
	}
}
