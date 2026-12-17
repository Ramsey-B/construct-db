package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Four hash scans of the exact retained immutable fixture, either scan-only or
// with one explicit join placement. No API, admission writes, metadata maintenance
// or schema changes. Run in its own 1GiB/2CPU diagnostic container.
func TestLakeScaleoutRawMemory(t *testing.T) {
	mode := os.Getenv("LAKE_SCALEOUT_RAW_MEMORY")
	if os.Getenv("LAKE_INTEGRATION") != "1" || (mode != "1" && mode != "semi" && mode != "mark" && mode != "direct" && mode != "hash-all") {
		t.Skip("explicit retained scan allocation diagnosis")
	}
	code, b := management(t, "GET", "/catalog/v1/config?warehouse="+coldWarehouse, nil)
	var cfg struct{ Defaults map[string]string }
	if code != 200 || json.Unmarshal(b, &cfg) != nil {
		t.Fatal("config")
	}
	code, b = management(t, "GET", "/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/generic/tables/"+coldRootTable, nil)
	var meta struct {
		Location string `json:"metadata-location"`
		Metadata struct {
			Snapshot int64 `json:"current-snapshot-id"`
		}
	}
	if code != 200 || json.Unmarshal(b, &meta) != nil || meta.Metadata.Snapshot != 2519629685367593235 {
		t.Fatal("retained snapshot")
	}
	db, err := recordOpener(coldWarehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var allocator string
	if err = db.QueryRow("SELECT value FROM duckdb_settings() WHERE name='allocator_background_threads'").Scan(&allocator); err != nil {
		t.Fatal(err)
	}
	t.Logf("allocator_background_threads=%s", allocator)
	statement := "SELECT count(*),count(*) FILTER(WHERE raw_bytes IS NULL OR content_hash IS DISTINCT FROM sha256(raw_bytes)) FROM iceberg_scan(?,snapshot_from_id:=?)"
	want := int64(33533)
	if mode != "1" {
		if _, err = db.Exec("CREATE TEMP TABLE proof AS SELECT record_id id,content_hash FROM iceberg_scan(?,snapshot_from_id:=?) WHERE CAST(substr(record_id,2) AS BIGINT)%8<2", meta.Location, meta.Metadata.Snapshot); err != nil {
			t.Fatal(err)
		}
		want = 8384
		selection := "sha256(raw_bytes) content_hash FROM iceberg_scan(?,snapshot_from_id:=?) WHERE record_id IN (SELECT id FROM proof)"
		if mode == "mark" {
			selection = "CASE WHEN record_id IN (SELECT id FROM proof) THEN sha256(raw_bytes) END content_hash FROM iceberg_scan(?,snapshot_from_id:=?)"
		}
		if mode == "hash-all" {
			selection = "sha256(raw_bytes) content_hash FROM iceberg_scan(?,snapshot_from_id:=?)"
		}
		statement = "WITH hashes AS MATERIALIZED(SELECT record_id,raw_bytes IS NULL missing," + selection + ") SELECT count(*),count(*) FILTER(WHERE r.record_id IS NULL OR r.missing OR r.content_hash IS DISTINCT FROM p.content_hash) FROM hashes r RIGHT JOIN proof p ON r.record_id=p.id"
		if mode == "direct" {
			statement = "SELECT count(*),count(*) FILTER(WHERE r.record_id IS NULL OR r.raw_bytes IS NULL OR sha256(r.raw_bytes) IS DISTINCT FROM p.content_hash) FROM iceberg_scan(?,snapshot_from_id:=?) r RIGHT JOIN proof p ON r.record_id=p.id"
			if _, err = db.Exec("SET disabled_optimizers='build_side_probe_side'"); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Logf("scan_mode=%s", mode)
	for i := 0; i < 4; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		start := time.Now()
		var n, bad int64
		err = db.QueryRowContext(ctx, statement, meta.Location, meta.Metadata.Snapshot).Scan(&n, &bad)
		cancel()
		if err != nil || n != want || bad != 0 {
			t.Fatal("full hash check", i, n, bad, err)
		}
		var engine int64
		if err = db.QueryRow("SELECT sum(memory_usage_bytes) FROM duckdb_memory()").Scan(&engine); err != nil {
			t.Fatal(err)
		}
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		status, _ := os.ReadFile("/proc/self/status")
		var rss []string
		for _, line := range strings.Split(string(status), "\n") {
			if strings.HasPrefix(line, "VmRSS:") || strings.HasPrefix(line, "RssAnon:") {
				rss = append(rss, line)
			}
		}
		t.Logf("iteration=%d ms=%d engine_bytes=%d go_heap_bytes=%d rss=%q", i, time.Since(start).Milliseconds(), engine, m.HeapAlloc, rss)
	}
}
