package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestIndexRangeDefinition(t *testing.T) {
	c, x := selectiveCatalog(t)
	x.PlacementSpan = 62500
	if x.validate(c) == nil {
		t.Fatal("range without stored placement accepted")
	}
	x.Placement = true
	if err := x.validate(c); err != nil {
		t.Fatal(err)
	}
	other := x
	other.PlacementSpan++
	if other.fingerprint(c) == x.fingerprint(c) {
		t.Fatal("range width not bound to coverage")
	}
	x.PlacementSpan = -1
	if x.validate(c) == nil {
		t.Fatal("negative range accepted")
	}
}

// Deliberately small file targets expose multi-file buckets on local data.
// They are NOT proposed production file sizes. Same data, target, row groups,
// logical compiler and engine limits; only the physical partitioning differs.
func TestScaleIndexRanges(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_INDEX_RANGES") != "1" {
		t.Skip("explicit native range-layout qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("index_ranges_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	pg := postgres(t)
	c, base := selectiveCatalog(t)
	base.Placement = true
	base.ID, base.Table = "bucket_only", "bucket_only"
	ranged := base
	ranged.ID, ranged.Table, ranged.PlacementSpan = "ranged", "ranged", 62500
	for _, q := range []string{
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',1)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_payload VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[],location BIGINT)",
		`CREATE TABLE lake.join_people AS SELECT 'a' AS tenant,'person-'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100000) t(i)`,
	} {
		runSQL(t, ctx, db, q)
	}
	for _, x := range []elementIndex{base, ranged} {
		if err := x.create(ctx, db, c, "a"); err != nil {
			t.Fatal(err)
		}
		runSQL(t, ctx, db, "CALL lake.set_option('target_file_size','128KB',table_name=>"+quote(x.Table)+")")
		runSQL(t, ctx, db, "CALL lake.set_option('parquet_row_group_size','2048',table_name=>"+quote(x.Table)+")")
	}
	runSQL(t, ctx, db, "CALL lake.set_option('parquet_row_group_size','2048',table_name=>'join_events')")
	scaleLog(t, "INDEX_RANGE_FIXTURE", map[string]any{"binding": binding, "range_span": ranged.PlacementSpan, "test_target_bytes": 128000, "production_file_size": false})
	start := 0
	for _, n := range []int{125000, 500000, 1000000} {
		// Typed data equivalent to selectiveFixture, without storing its irrelevant
		// 1-KiB noise twice in this layout-only test. Placement is publisher-owned.
		for start < n {
			end := min(start+20000, n)
			runSQL(t, ctx, db, fmt.Sprintf(`INSERT INTO lake.join_events SELECT 'a','s'||i::VARCHAR,'a'||(i%%4)::VARCHAR,'u'||((i//4)%%25000)::VARCHAR,'',CASE i%%6 WHEN 0 THEN [{'label':'item-'||((i//6)%%10000)::VARCHAR,'state':'ready'}] WHEN 1 THEN [{'label':'item-'||((i//6)%%10000)::VARCHAR,'state':'ready'},{'label':'item-'||((i//6)%%10000)::VARCHAR,'state':'ready'}] WHEN 2 THEN [{'label':'item-'||((i//6)%%10000)::VARCHAR,'state':'other'},{'label':'other-'||((i//6)%%10000)::VARCHAR,'state':'ready'}] WHEN 3 THEN NULL ELSE [] END,i+1 FROM range(%d,%d) t(i)`, start, end))
			start = end
		}
		for _, x := range []elementIndex{base, ranged} {
			began := time.Now()
			var buildErr error
			if x.PlacementSpan == 0 {
				buildErr = rangeStripedRebuild(ctx, db, c, x)
			} else {
				buildErr = x.rebuild(ctx, db, c, "a")
			}
			if err := buildErr; err != nil {
				t.Fatal("rebuild", x.Table, n, err)
			}
			var files, bytes, largest int64
			if err := pg.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(f.file_size_bytes),0),coalesce(max(f.file_size_bytes),0) FROM `+binding+`.ducklake_data_file f JOIN `+binding+`.ducklake_table t ON t.table_id=f.table_id WHERE f.end_snapshot IS NULL AND t.end_snapshot IS NULL AND t.table_name=$1`, x.Table).Scan(&files, &bytes, &largest); err != nil {
				t.Fatal(err)
			}
			scaleLog(t, "INDEX_RANGE_STORAGE", map[string]any{"records": n, "layout": x.Table, "active_files": files, "active_bytes": bytes, "largest_file_bytes": largest, "rebuild_ms": time.Since(began).Milliseconds()})
		}
		// Independent engine: avoids sharing the writer's DuckDB data cache, but
		// does NOT flush host/MinIO/OS caches or claim a cold-storage benchmark.
		reader := openLake(t, ctx, binding, false)
		for pass, x := range []elementIndex{base, ranged, ranged, base} {
			for v := 0; v < 4; v++ {
				tx, err := reader.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				route, err := x.routeSnapshot(ctx, tx, c, selectivePlan(v), "a", false)
				if err != nil || route.Name != "element_index" {
					t.Fatal("indexed route lost", err, route.Name)
				}
				metric := rangeProfile(t, ctx, tx, func() error {
					var got int64
					if e := tx.QueryRowContext(ctx, route.SQL, route.Args...).Scan(&got); e != nil {
						return e
					}
					if got != selectiveOracle(n, v, nil) {
						return fmt.Errorf("wrong answer variant=%d got=%d", v, got)
					}
					return nil
				})
				tx.Rollback()
				metric["records"], metric["layout"], metric["variant"], metric["pass"] = n, x.Table, v, pass
				metric["routing_us"] = (route.MetadataTime + route.CompileTime).Microseconds()
				scaleLog(t, "INDEX_RANGE_QUERY", metric)
			}
		}
		reader.Close()
		for pass, path := range []struct {
			x      elementIndex
			values bool
		}{{base, false}, {base, true}, {ranged, true}, {ranged, true}, {base, true}, {base, false}} {
			x := path.x
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			before := map[string]int64{"s60006": 60007, "s60007": 60008}
			route, err := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
			if err != nil || !route.complete {
				t.Fatal("missing old-element route", err)
			}
			if !path.values {
				route.anchorsComplete = false // Complete bucket-only control, no truncation.
			}
			metric := rangeProfile(t, ctx, tx, func() error {
				return x.deleteLocated(ctx, tx, c, "a", 1, before, route, nil)
			})
			var remaining, total int64
			q := "SELECT count(*) FILTER (WHERE parent_id IN ('s60006','s60007')),count(*) FROM lake." + scaleIdentifier(x.Table)
			if err := tx.QueryRowContext(ctx, q).Scan(&remaining, &total); err != nil || remaining != 0 {
				t.Fatal("target elements remain", err, remaining)
			}
			var expected int64
			if err := tx.QueryRowContext(ctx, "SELECT coalesce(sum(len(p_items)),0)-3 FROM lake.join_events").Scan(&expected); err != nil || total != expected {
				t.Fatal("removed unrelated elements", err, total, expected)
			}
			tx.Rollback()
			if path.values && metric["files"] != 1 {
				t.Fatal("range-local DELETE not bounded to one fixture file", metric)
			}
			if n == 1000000 && !path.values && metric["files"].(int) <= 1 {
				t.Fatal("fixture failed to exercise within-bucket file growth", metric)
			}
			metric["records"], metric["layout"], metric["pass"] = n, x.Table, pass
			metric["old_value_route"] = path.values
			scaleLog(t, "INDEX_RANGE_DELETE", metric)
		}
	}
	rangeAnchorBudget(t, ctx, db, c, base)
	db.Close()
	// Reuse the full source/locator/index replacement and recovery regression,
	// now with range partitioning enabled, not only DELETE microbenchmarks.
	if !t.Run("mixed_publication", TestScaleLocatorMixed) {
		return
	}
	scaleLog(t, "INDEX_RANGES_COMPLETE", map[string]any{"growth_stages": 3, "exact_queries": 48, "rolled_back_deletions": 18, "mixed_publication": true, "production_api": false, "capacity_gate": false})
}

// The pinned partitioned writer did not enforce the 128-KB file target (a
// million-parent baseline still had one file per bucket). Construct sorted
// stripes explicitly so a passing result cannot mistake that for a scale test.
// This is a test-fixture builder, not the production rebuild protocol: source
// writes are absent, coverage is false throughout construction, and each stripe
// commits separately. A real online rebuild needs generation staging/fencing.
func rangeStripedRebuild(ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) error {
	if err := x.validatePlacementIdentity(ctx, db, c, "a"); err != nil {
		return err
	}
	q, err := x.selectElements(c, "")
	if err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "UPDATE lake.index_coverage SET complete=false WHERE index_id=?", x.ID); err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "DELETE FROM lake."+scaleIdentifier(x.Table)); err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE range_build AS SELECT *,row_number() OVER (ORDER BY e0,"+x.parentIdentity()+",element_ordinal) AS file_row FROM ("+q+")", "a"); err != nil {
		return err
	}
	var count int64
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM range_build").Scan(&count); err != nil {
		return err
	}
	for start := int64(0); start < count; start += 62500 {
		if _, err = db.ExecContext(ctx, "INSERT INTO lake."+scaleIdentifier(x.Table)+" SELECT * EXCLUDE(file_row) FROM range_build WHERE file_row>? AND file_row<=? ORDER BY bucket,e0,"+x.parentIdentity()+",element_ordinal", start, start+62500); err != nil {
			return err
		}
	}
	if _, err = db.ExecContext(ctx, "DROP TABLE range_build"); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	revision, err := indexEpoch(ctx, tx, x.Source, "a")
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM lake.index_coverage WHERE index_id=? AND tenant='a'", x.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.index_coverage VALUES (?,'a',?,?,true)", x.ID, revision, x.fingerprint(c)); err != nil {
		return err
	}
	return tx.Commit()
}

func rangeAnchorBudget(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) {
	for _, items := range []string{
		"list_transform(range(1025),i->struct_pack(label:='budget-'||i::VARCHAR,state:='ready'))",
		"[struct_pack(label:=repeat('x',262145),state:='ready')]",
	} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.join_events VALUES ('a','budget','a0','u7','',"+items+",2000001)"); err != nil {
			t.Fatal(err)
		}
		q, err := x.selectElements(c, " AND r.location=2000001")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake."+scaleIdentifier(x.Table)+" "+q, "a"); err != nil {
			t.Fatal(err)
		}
		before := map[string]int64{"budget": 2000001}
		route, err := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
		if err != nil || !route.complete || route.anchorsComplete || len(route.anchors) != 0 {
			t.Fatal("over-budget route truncated instead of safe fallback", err)
		}
		if err = x.deleteLocated(ctx, tx, c, "a", 1, before, route, nil); err != nil {
			t.Fatal(err)
		}
		var left int64
		if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake."+scaleIdentifier(x.Table)+" WHERE parent_id='budget'").Scan(&left); err != nil || left != 0 {
			t.Fatal("over-budget fallback incomplete", err, left)
		}
		tx.Rollback()
	}
	scaleLog(t, "INDEX_ANCHOR_BUDGET", map[string]any{"cardinality_fallback": true, "byte_fallback": true})
}

func rangeProfile(t *testing.T, ctx context.Context, tx *sql.Tx, work func() error) map[string]any {
	t.Helper()
	path := filepath.Join(t.TempDir(), "profile.json")
	for _, q := range []string{"SET enable_profiling='json'", "SET profiling_mode='detailed'", "SET profiling_output=" + quote(path)} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	err := work()
	elapsed := time.Since(start)
	_, off := tx.ExecContext(ctx, "PRAGMA disable_profiling")
	if err != nil || off != nil {
		t.Fatal("profiled operation", err, off)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var p map[string]any
	if err = json.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	files, found := locatorFiles(p)
	if !found {
		t.Fatal("missing native file-read metric", string(b))
	}
	ops := map[string]float64{}
	var visit func(map[string]any)
	visit = func(node map[string]any) {
		if name, ok := node["operator_name"].(string); ok {
			seconds, _ := node["operator_timing"].(float64)
			ops[name] += seconds * 1e6
		}
		children, _ := node["children"].([]any)
		for _, child := range children {
			if n, ok := child.(map[string]any); ok {
				visit(n)
			}
		}
	}
	visit(p)
	return map[string]any{"files": files, "elapsed_us": elapsed.Microseconds(), "profile_bytes_read": p["total_bytes_read"], "operator_us": ops, "native_latency_s": p["latency"], "native_cpu_s": p["cpu_time"], "planner_s": p["planner"], "optimizer_s": p["all_optimizers"], "physical_planner_s": p["physical_planner"], "rows_scanned": p["cumulative_rows_scanned"], "peak_buffer_bytes": p["system_peak_buffer_memory"], "peak_temp_bytes": p["system_peak_temp_dir_size"]}
}
