package tests

import (
	"context"
	"database/sql"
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

	"jsonstorage/internal/records"
)

func TestProcessPeriodicCatalogReclamation(t *testing.T) {
	binary := os.Getenv("TEST_APP_BINARY")
	if binary == "" {
		t.Skip("Compose supplies the application binary")
	}
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := records.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Write(context.Background(), "periodic", []records.Input{{RecordID: "r", Data: json.RawMessage(`{"n":0.123456789123456781}`)}}, false, "seed")
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	s.Close()
	db, err := sql.Open("duckdb", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE padding AS SELECT sha256(i::VARCHAR) v FROM range(500000) t(i); CHECKPOINT;
CREATE TABLE tail_anchor AS SELECT sha256(i::VARCHAR) v FROM range(500000,510000) t(i); CHECKPOINT;
DROP TABLE padding; CHECKPOINT;`)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	if info, e := os.Stat(path); e == nil {
		t.Logf("seed catalog bytes=%d", info.Size())
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	cmd := exec.Command(binary)
	cmd.Env = append(os.Environ(), fmt.Sprintf("APP_PORT=%d", port), "CATALOG_PATH="+path, "PLANNER_PROVIDER=disabled", "QUERY_READ_MODE=heads", "OBJECT_STORE_ENDPOINT=", "MAINTENANCE_ENABLED=false", "OPTIMIZER_ENABLED=false", "PAYLOAD_EVICTION_ENABLED=false", "WRITE_FLUSH_MAX_AGE=1h", "CATALOG_REBUILD_ON_START=false", "CATALOG_RECLAMATION_ENABLED=true", "CATALOG_RECLAMATION_INTERVAL=50ms")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	client := http.Client{Timeout: 5 * time.Second}
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(30 * time.Second)
	var generation string
	for time.Now().Before(deadline) {
		b, e := os.ReadFile(filepath.Join(path+".generations", "CURRENT"))
		var selector struct {
			Generation string `json:"generation"`
		}
		if e == nil && json.Unmarshal(b, &selector) == nil && selector.Generation != "legacy" {
			generation = selector.Generation
			if _, e = os.Stat(path); os.IsNotExist(e) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if generation == "" || generation == "legacy" {
		if info, e := os.Stat(path); e == nil {
			t.Logf("catalog after startup bytes=%d", info.Size())
		}
		if resp, e := client.Get(base + "/v1/storage/status"); e == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			t.Log(string(body))
		}
		t.Fatal("periodic worker did not activate a candidate")
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("retired legacy file was not cleaned", err)
	}
	resp, err := client.Post(base+"/v1/records/get", "application/json", strings.NewReader(`{"tenant_id":"periodic","record_id":"r"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	var got records.Record
	want, _ := records.CanonicalJSON(json.RawMessage(`{"n":0.123456789123456781}`))
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(b, &got) != nil || string(got.Data) != string(want) {
		t.Fatal(string(b), resp.StatusCode, err)
	}
	// Several timer ticks must not defeat the durable one-hour cooldown.
	time.Sleep(200 * time.Millisecond)
	b, err = os.ReadFile(filepath.Join(path+".generations", "CURRENT"))
	if err != nil {
		t.Fatal(err)
	}
	var after struct {
		Generation string `json:"generation"`
	}
	if json.Unmarshal(b, &after) != nil || after.Generation != generation {
		t.Fatal("timer ignored cooldown")
	}
}
