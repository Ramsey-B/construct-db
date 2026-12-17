package lakecontract

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

// Explicit read-only isolation over the retained failed physical layout.
func TestLakeConsolidatedScanDiagnostic(t *testing.T) {
	warehouse := os.Getenv("LAKE_CONSOLIDATED_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained fixture only")
	}
	state := batchState(t, warehouse)
	for _, cache := range []bool{false} {
		for _, expression := range []string{"sum(octet_length(raw_bytes))", "count(*) FILTER (WHERE content_hash IS DISTINCT FROM sha256(raw_bytes))"} {
			db, err := recordOpener(warehouse)(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(fmt.Sprintf("SET enable_external_file_cache=%t", cache)); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec("SET disable_parquet_prefetching=true"); err != nil {
				t.Fatal(err)
			}
			var file string
			if err = db.QueryRow("SELECT file_path FROM iceberg_metadata(?) WHERE content='EXISTING' AND status!='DELETED'", state.path).Scan(&file); err != nil {
				t.Fatal(err)
			}
			var compressed, uncompressed int64
			if err = db.QueryRow("SELECT sum(total_compressed_size),sum(total_uncompressed_size) FROM parquet_metadata(?) WHERE path_in_schema='raw_bytes'", file).Scan(&compressed, &uncompressed); err != nil {
				t.Fatal(err)
			}
			var encoding string
			if err = db.QueryRow("SELECT encodings FROM parquet_metadata(?) WHERE path_in_schema='raw_bytes' LIMIT 1", file).Scan(&encoding); err != nil {
				t.Fatal(err)
			}
			t.Logf("prefetch=false encoding=%s", encoding)
			var result int64
			start := time.Now()
			err = db.QueryRow("SELECT "+expression+" FROM read_parquet(?)", file).Scan(&result)
			t.Logf("cache=%t expression=%s compressed=%d uncompressed=%d result=%d elapsed_ms=%d error=%v", cache, expression, compressed, uncompressed, result, time.Since(start).Milliseconds(), err)
			db.Close()
		}
	}
}

// Retained oversized DIRECT-SQL layout reproduction, not a product writer test.
// It bypasses both publication byte bounds and the Go compaction layout policy.
// Keep explicitly runnable for upstream decoder investigation; the passing
// production-writer layout gate is TestLakePhysicalLayout.
func TestLakeConsolidatedValidation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_UNBOUNDED_LAYOUT") != "1" {
		t.Skip("explicit oversized direct-SQL decoder reproduction")
	}
	ctx := context.Background()
	warehouse, _, _, admission, col := queueFixture(t)
	state := batchState(t, warehouse)
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("SET memory_limit='1GB'; CREATE TEMP TABLE seed AS SELECT * FROM " + state.table); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 2048; start += 32 {
		placeholders := []string{}
		args := []any{}
		for i := start; i < start+32; i++ {
			placeholders = append(placeholders, "(?,?)")
			args = append(args, fmt.Sprintf("r%06d", i), coldArrayRaw(i))
		}
		// Source-bound complete evidence is sufficient here; schema drift is forced
		// below so the query cannot skip original-document contract validation.
		args = append([]any{col.TenantID, col.CollectionID, col.TenantID, col.CollectionID}, args...)
		_, err = db.Exec("INSERT INTO seed SELECT ?,?,id,1,'fixture',false,encode(raw),sha256(encode(raw)),encode(json_object('version','json-profile-v4','source',json_object('tenant_id',?,'collection_id',?,'slice',id,'snapshot','1'),'coverage_complete',true)::VARCHAR),false FROM (VALUES "+strings.Join(placeholders, ",")+") v(id,raw)", args...)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("INSERT INTO " + state.table + " SELECT * FROM seed"); err != nil {
		t.Fatal(err)
	}
	state = batchState(t, warehouse)
	if state.addedFiles != 1 {
		t.Fatalf("fixture not consolidated: %+v", state)
	}
	// Inspect actual Parquet layout, not just a snapshot's row counter.
	var files, groups, rows int
	var file string
	if err = db.QueryRow("SELECT file_path FROM iceberg_metadata(?) WHERE content='EXISTING' AND status!='DELETED'", state.path).Scan(&file); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRow("SELECT count(DISTINCT file_name),count(DISTINCT (file_name,row_group_id)),max(row_group_num_rows) FROM parquet_metadata(?)", file).Scan(&files, &groups, &rows); err != nil {
		t.Fatal(err)
	}
	if files != 1 || groups != 1 || rows != 2048 {
		t.Fatalf("physical layout files=%d groups=%d rows=%d", files, groups, rows)
	}
	db.Close()
	t.Logf("warehouse=%s files=%d row_groups=%d rows=%d raw_mib=128 seed_engine_closed=true", warehouse, files, groups, rows)
	cat := lakerecords.QueryCatalog{Tenant: col.TenantID, Collections: map[string]lakerecords.QueryCollection{col.CollectionID: {
		ValidateTypes: true, Fields: map[string]lakerecords.QueryField{
			"key":      {Path: []string{"recordKey"}, Type: "string"},
			"country":  {Path: []string{"country"}, Type: "string"},
			"sponsor":  {Path: []string{"sponsor"}, Type: "string"},
			"artifact": {Path: []string{"artifact"}, Type: "string"},
			"cost":     {Path: []string{"cost"}, Type: "integer"},
			"kind":     {Array: []string{"checks"}, Path: []string{"kind"}, Type: "string"},
			"active":   {Array: []string{"checks"}, Path: []string{"active"}, Type: "boolean"},
		},
	}}}
	for _, mode := range []string{"count", "sum", "records"} {
		reader := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		cut, err := reader.Capture(ctx, col.TenantID, []string{col.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		plan := lakerecords.QueryPlan{Collection: col.CollectionID, Output: "left", Mode: mode, Predicates: []lakerecords.QueryPredicate{
			lakeEq("left", "country", `"US"`), lakeEq("left", "sponsor", `"patron"`), lakeEq("left", "artifact", `"painting"`),
			lakeEq("left", "kind", `"approved"`), lakeEq("left", "active", `true`),
		}}
		if mode == "sum" {
			plan.SumField = "cost"
		}
		if mode == "records" {
			plan.Predicates = append(plan.Predicates, lakeEq("left", "key", `"r000000"`))
		}
		start := time.Now()
		got, err := reader.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
		elapsed := time.Since(start)
		reader.Close()
		want := volumeWant(2048, mode)
		if err != nil || !got.Complete || got.Count != want.Count {
			t.Fatalf("mode=%s count=%d error=%v complete=%v", mode, got.Count, err, got.Complete)
		}
		if mode == "sum" && (got.Sum == nil || *got.Sum != *want.Sum) {
			t.Fatal("inexact sum", got.Sum)
		}
		if mode == "records" && (len(got.Records) != 1 || got.Records[0].ID != "r000000" || got.Records[0].Raw != coldArrayRaw(0)) {
			t.Fatal("original bytes changed")
		}
		rss := ""
		if b, e := os.ReadFile("/proc/self/status"); e == nil {
			for _, line := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(line, "VmHWM:") {
					rss = line
				}
			}
		}
		t.Logf("mode=%s count=%d exact=true elapsed_ms=%d process_peak_including_seed=%s", mode, got.Count, elapsed.Milliseconds(), rss)
	}
}
