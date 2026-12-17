package lakecontract

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"syscall"
	"testing"
	"time"
)

// Same immutable raw population on either side of the private test network.
// No API/planner, joins, writes, maintenance, cache warm-up or timeout retries.
func TestLakeScaleoutScanTransport(t *testing.T) {
	if os.Getenv("LAKE_SCALEOUT_SCAN") != "1" {
		t.Skip("explicit source/network attribution")
	}
	catalog, bucket := os.Getenv("LAKE_SCAN_CATALOG"), os.Getenv("LAKE_SCAN_BUCKET")
	if !((catalog == "http://catalog:8181" && bucket == "lake-maintenance-handoff:19000") || (catalog == "http://192.168.5.1:18191" && bucket == "192.168.5.1:19010") || (catalog == "http://192.168.5.3:18191" && bucket == "192.168.5.3:19010")) {
		t.Fatal("only private synthetic fixture origins allowed")
	}
	get := func(url string, out any) {
		t.Helper()
		r, err := (&http.Client{Timeout: 5 * time.Second}).Get(url)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		if r.StatusCode != 200 || json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(out) != nil {
			t.Fatal("bounded fixture metadata/metrics")
		}
	}
	var cfg struct{ Defaults map[string]string }
	get(catalog+"/catalog/v1/config?warehouse="+coldWarehouse, &cfg)
	var meta struct {
		Location string `json:"metadata-location"`
		Metadata struct {
			Snapshots []struct {
				ID int64 `json:"snapshot-id"`
			} `json:"snapshots"`
		} `json:"metadata"`
	}
	get(catalog+"/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/generic/tables/"+coldRootTable, &meta)
	const snapshot int64 = 2519629685367593235
	found := false
	for _, s := range meta.Metadata.Snapshots {
		found = found || s.ID == snapshot
	}
	if !found || meta.Location == "" {
		t.Fatal("original compacted immutable snapshot missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	db, err := recordOpenerEndpoints(coldWarehouse, catalog+"/catalog", bucket)(ctx)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var before, after publicationReadCost
	get("http://"+bucket+"/__qualification/metrics", &before)
	var r0, r1 syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &r0); err != nil {
		t.Fatal(err)
	}
	t.Logf("scan_boundary start unix_ms=%d snapshot=%d", time.Now().UnixMilli(), snapshot)
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Second)
	start := time.Now()
	var rows, bad, rawBytes int64
	err = db.QueryRowContext(ctx, "SELECT count(*),count(*) FILTER(WHERE raw_bytes IS NULL OR content_hash IS DISTINCT FROM sha256(raw_bytes)),sum(octet_length(raw_bytes)) FROM iceberg_scan(?,snapshot_from_id:=?)", meta.Location, snapshot).Scan(&rows, &bad, &rawBytes)
	elapsed := time.Since(start)
	cancel()
	if e := syscall.Getrusage(syscall.RUSAGE_SELF, &r1); e != nil {
		t.Fatal(e)
	}
	get("http://"+bucket+"/__qualification/metrics", &after)
	events, _ := os.ReadFile("/sys/fs/cgroup/memory.events")
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	result := map[string]any{"elapsed_ms": elapsed.Milliseconds(), "rows": rows, "bad": bad, "raw_bytes": rawBytes, "requests": after.Requests - before.Requests, "download_bytes": after.Download - before.Download, "parquet_bytes": after.ParquetBytes - before.ParquetBytes, "user_us": r1.Utime.Nano()/1000 - r0.Utime.Nano()/1000, "system_us": r1.Stime.Nano()/1000 - r0.Stime.Nano()/1000, "memory_events": string(events), "memory_peak": string(peak)}
	wire, _ := json.Marshal(result)
	t.Logf("scan_result %s", wire)
	t.Logf("scan_boundary end unix_ms=%d", time.Now().UnixMilli())
	if err != nil || rows != 33533 || bad != 0 || rawBytes < 2_000_000_000 {
		t.Fatal("same-population full integrity scan", err, rows, bad, rawBytes)
	}
}
