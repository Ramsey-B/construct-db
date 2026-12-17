package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Scratch-layout control, not publication or API qualification. No writes.
func TestLakeScaleoutLayout(t *testing.T) {
	mode := os.Getenv("LAKE_LAYOUT_CONTROL")
	if mode != "verify" && mode != "source" && mode != "candidate" {
		t.Skip("explicit file-layout control")
	}
	wire, err := os.ReadFile("/tmp/layout-fanout.json")
	if err != nil || len(wire) > 128<<10 {
		t.Fatal("bounded layout manifest", err)
	}
	var layout struct {
		Metadata   string
		Snapshot   int64
		InputFiles int
		InputBytes int64
		Rows       int64
		Files      []struct {
			Path        string
			Rows, Bytes int64
		}
	}
	if json.Unmarshal(wire, &layout) != nil || layout.Snapshot != 2519629685367593235 || layout.Rows != 33533 || layout.InputFiles != 1009 || len(layout.Files) == 0 || len(layout.Files) >= layout.InputFiles {
		t.Fatal("unqualified layout")
	}
	if !strings.HasPrefix(layout.Metadata, "s3://lake-preflight/") {
		t.Fatal("non-fixture metadata")
	}
	var paths []string
	var rows int64
	seen := map[string]bool{}
	for _, f := range layout.Files {
		if !strings.HasPrefix(f.Path, "s3://lake-preflight/") || !strings.HasSuffix(f.Path, ".parquet") || seen[f.Path] || f.Rows < 1 || f.Bytes < 1 {
			t.Fatal("invalid fixture output")
		}
		seen[f.Path] = true
		paths = append(paths, f.Path)
		rows += f.Rows
	}
	if rows != layout.Rows {
		t.Fatal("output population")
	}
	catalog, bucket := "http://catalog:8181/catalog", "lake-maintenance-handoff:19000"
	if v := os.Getenv("LAKE_LAYOUT_REMOTE"); v != "" {
		if v != "192.168.5.1" && v != "192.168.5.3" {
			t.Fatal("private fixture route only")
		}
		catalog, bucket = "http://"+v+":18191/catalog", v+":19010"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db, err := recordOpenerEndpoints(coldWarehouse, catalog, bucket)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	source, args := "iceberg_scan(?,snapshot_from_id:=?)", []any{layout.Metadata, layout.Snapshot}
	if mode == "verify" {
		// database/sql Rows iteration does not guarantee native result streaming.
		// Keep each materialized result to one bounded source/output file, while
		// still fingerprinting every native value of every row, not a sample.
		b, e := os.ReadFile("/tmp/layout-fanout-source.json")
		var inputs []string
		if e != nil || len(b) > 512<<10 || json.Unmarshal(b, &inputs) != nil || len(inputs) != 1009 {
			t.Fatal("pinned input inventory", e)
		}
		fingerprint := func(label string, files []string) map[string][sha256.Size]byte {
			t.Helper()
			out := map[string][sha256.Size]byte{}
			names := map[string]bool{}
			for i, path := range files {
				if !strings.HasPrefix(path, "s3://lake-preflight/") || !strings.HasSuffix(path, ".parquet") || names[path] {
					t.Fatal("source file identity")
				}
				names[path] = true
				part := compactQueryRows(t, ctx, db, "SELECT * FROM read_parquet(?)", path)
				for id, digest := range part {
					if _, exists := out[id]; exists {
						t.Fatal("duplicate identity across files")
					}
					out[id] = digest
				}
				if i%100 == 0 {
					t.Logf("layout_oracle phase=%s files=%d/%d rows=%d", label, i+1, len(files), len(out))
				}
			}
			return out
		}
		want := fingerprint("source", inputs)
		got := fingerprint("candidate", paths)
		if len(want) != 33533 || !reflect.DeepEqual(want, got) {
			t.Fatal("all-column original-byte/profile/projection equality failed", len(want), len(got))
		}
		t.Logf("layout_exact rows=%d every_native_column=true source_snapshot=%d scratch_files=%d", len(want), layout.Snapshot, len(paths))
		return
	}
	if mode == "candidate" {
		source, args = "read_parquet(?)", []any{paths}
	}
	meter := func() publicationReadCost {
		t.Helper()
		var m publicationReadCost
		r, e := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + bucket + "/__qualification/metrics")
		if e != nil {
			t.Fatal(e)
		}
		defer r.Body.Close()
		if r.StatusCode != 200 || json.NewDecoder(r.Body).Decode(&m) != nil {
			t.Fatal("meter unavailable")
		}
		return m
	}
	before := meter()
	var r0, r1 syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &r0); err != nil {
		t.Fatal(err)
	}
	queryCtx, stop := context.WithTimeout(ctx, 20*time.Second)
	began := time.Now()
	var count, bad, raw int64
	err = db.QueryRowContext(queryCtx, "SELECT count(*),count(*) FILTER(WHERE raw_bytes IS NULL OR content_hash IS DISTINCT FROM sha256(raw_bytes)),sum(octet_length(raw_bytes)) FROM "+source, args...).Scan(&count, &bad, &raw)
	elapsed := time.Since(began)
	stop()
	if e := syscall.Getrusage(syscall.RUSAGE_SELF, &r1); e != nil {
		t.Fatal(e)
	}
	after := meter()
	events, _ := os.ReadFile("/sys/fs/cgroup/memory.events")
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	result := map[string]any{"mode": mode, "elapsed_ms": elapsed.Milliseconds(), "rows": count, "bad": bad, "raw_bytes": raw, "requests": after.Requests - before.Requests, "download_bytes": after.Download - before.Download, "parquet_bytes": after.ParquetBytes - before.ParquetBytes, "user_us": r1.Utime.Nano()/1000 - r0.Utime.Nano()/1000, "system_us": r1.Stime.Nano()/1000 - r0.Stime.Nano()/1000, "memory_events": string(events), "memory_peak": string(peak)}
	out, _ := json.Marshal(result)
	t.Logf("layout_scan %s", out)
	if err != nil || count != 33533 || bad != 0 || raw != 2203882442 {
		t.Fatal("inexact scan", err, count, bad, raw)
	}
}
