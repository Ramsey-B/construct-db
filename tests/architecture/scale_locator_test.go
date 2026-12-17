package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

// Qualify placement pruning plus versioned locator publication. Placement keys
// are discovered from stored rows, never computed from external ID syntax.
func TestScaleLocator(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SCALE_LOCATOR") != "1" {
		t.Skip("native qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("locator_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	runSQL(t, ctx, db, "CREATE TABLE lake.records(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT)")
	for start := 0; start < 1000000; start += 20000 {
		// A physical write-placement key, assigned by the publisher, not an
		// interpretation of the caller's opaque ID. New versions get new keys.
		runSQL(t, ctx, db, fmt.Sprintf("INSERT INTO lake.records SELECT *, %d+row_number() OVER () FROM (%s)", start, selectiveFixture(start, start+20000)))
	}
	scaleLog(t, "LOCATOR_FIXTURE", map[string]any{"binding": binding, "records": 1000000})
	pg := postgres(t)
	ns := fmt.Sprintf("locator_index_%d", time.Now().UnixNano())
	l, err := authority.CreateLocator(ctx, pg, ns, binding+"/records")
	if err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, db, "CREATE TABLE lake.locator_epoch AS SELECT 1::BIGINT AS revision")
	pinned, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	err = l.Build(ctx, "records", "a", 1, 1000000, func(emit func([]authority.RecordLocation) error) error {
		rows, err := pinned.QueryContext(ctx, "SELECT id,location FROM lake.records WHERE tenant='a'")
		if err != nil {
			return err
		}
		defer rows.Close()
		page := make([]authority.RecordLocation, 0, 1024)
		for rows.Next() {
			var item authority.RecordLocation
			if err = rows.Scan(&item.ID, &item.Key); err != nil {
				return err
			}
			page = append(page, item)
			if len(page) == 1024 {
				if err = emit(page); err != nil {
					return err
				}
				page = page[:0]
			}
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if len(page) > 0 {
			return emit(page)
		}
		return nil
	})
	pinned.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	var size int64
	if err = pg.QueryRowContext(ctx, "SELECT pg_total_relation_size($1::regclass)", ns+".locations").Scan(&size); err != nil {
		t.Fatal(err)
	}
	scaleLog(t, "LOCATOR_BACKFILL", map[string]any{"records": 1000000, "elapsed_ms": time.Since(started).Milliseconds(), "relation_bytes_including_indexes": size, "namespace": ns})
	for _, dispersed := range []bool{false, true} {
		ids := []string{}
		count := 64
		if dispersed {
			count = 8
		}
		for i := 0; i < count; i++ {
			n := i
			if dispersed {
				n = i * 120000
			}
			ids = append(ids, fmt.Sprintf("s%d", n))
		}
		args := []any{"a"}
		predicates := []string{}
		for _, id := range ids {
			args = append(args, id)
			predicates = append(predicates, fmt.Sprintf("id=$%d", len(args)))
		}
		lookupStart := time.Now()
		locations, err := l.Resolve(ctx, "records", "a", 1, ids)
		if err != nil || len(locations) != len(ids) {
			t.Fatal("location discovery", err, locations)
		}
		scaleLog(t, "LOCATOR_LOOKUP", map[string]any{"ids": len(ids), "dispersed": dispersed, "elapsed_us": time.Since(lookupStart).Microseconds()})
		var explain string
		if err = pg.QueryRowContext(ctx, "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT id,key FROM "+ns+".locations WHERE source=$1 AND tenant=$2 AND id=ANY($3::text[]) AND first<=$4 AND (last IS NULL OR last>$4)", "records", "a", ids, 1).Scan(&explain); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(explain, `"Node Type": "Seq Scan"`) || !strings.Contains(explain, `"Index Name"`) {
			t.Fatal("locator did not use indexed access", explain)
		}
		scaleLog(t, "LOCATOR_PG_PLAN", map[string]any{"ids": len(ids), "plan": json.RawMessage(explain)})
		baseline := map[string]string{}
		for _, byRow := range []bool{false, true} {
			predicates = nil
			args = []any{"a"}
			for _, id := range ids {
				field := "id"
				var value any = id
				if byRow {
					field = "location"
					value = locations[id]
				}
				args = append(args, value)
				predicates = append(predicates, fmt.Sprintf("%s=$%d", field, len(args)))
			}
			path := "/tmp/locator-profile.json"
			runSQL(t, ctx, db, "SET enable_profiling='json'")
			runSQL(t, ctx, db, "SET profiling_output="+quote(path))
			start := time.Now()
			rows, err := db.QueryContext(ctx, "SELECT id,location,data FROM lake.records WHERE tenant=$1 AND ("+strings.Join(predicates, " OR ")+")", args...)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			for rows.Next() {
				var id, data string
				var row int64
				if err := rows.Scan(&id, &row, &data); err != nil {
					t.Fatal(err)
				}
				want, ok := locations[id]
				if !ok || want != row || seen[id] || !json.Valid([]byte(data)) {
					t.Fatal("incorrect located row", id, row)
				}
				seen[id] = true
				if !byRow {
					baseline[id] = data
				} else if data != baseline[id] {
					t.Fatal("located payload differs from ID lookup", id)
				}
			}
			err = rows.Err()
			rows.Close()
			elapsed := time.Since(start)
			runSQL(t, ctx, db, "PRAGMA disable_profiling")
			if err != nil || len(seen) != len(ids) {
				t.Fatal("located set mismatch", err, seen)
			}
			body, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var profile map[string]any
			if err = json.Unmarshal(body, &profile); err != nil {
				t.Fatal(err)
			}
			files, found := locatorFiles(profile)
			scaleLog(t, "LOCATOR_SCAN", map[string]any{"dispersed": dispersed, "stored_location": byRow, "files": files, "file_metric_found": found, "elapsed_us": elapsed.Microseconds(), "profile": profile})
			limit := 1
			if dispersed {
				limit = len(ids)
			}
			if byRow && (!found || files > limit) {
				t.Errorf("row locator did not bound source files: dispersed=%v files=%d found=%v", dispersed, files, found)
			}
		}
	}
	// The publisher's placement key is a normal stored change-feed column.
	// Use a different source so this capability probe cannot invalidate the
	// completed records generation without advancing its publication revision.
	runSQL(t, ctx, db, "CREATE TABLE lake.cdf_records AS SELECT * FROM lake.records LIMIT 0")
	runSQL(t, ctx, db, "INSERT INTO lake.cdf_records VALUES ('a','new','{}',1000001)")
	var snapshot int64
	if err := db.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	var id string
	var rowid int64
	if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT id,location FROM lake.table_insertions('cdf_records',%d,%d)", snapshot, snapshot)).Scan(&id, &rowid); err != nil {
		t.Fatal(err)
	}
	if id != "new" {
		t.Fatal("change feed returned wrong insertion", id)
	}
	scaleLog(t, "LOCATOR_CHANGE_FEED", map[string]any{"snapshot": snapshot, "id": id, "location": rowid})
	locatorLifecycle(t, ctx, db, openLake(t, ctx, binding, false), pg, l, ns, binding)
	if !t.Failed() {
		peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
		scaleLog(t, "LOCATOR_COMPLETE", map[string]any{"peak_cgroup_bytes": strings.TrimSpace(string(peak)), "production_api": false})
	}
}

func locatorLifecycle(t *testing.T, ctx context.Context, db, reader, pg *sql.DB, l *authority.Locator, ns, binding string) {
	t.Helper()
	old, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Rollback()
	var revision int64
	if err = old.QueryRowContext(ctx, "SELECT revision FROM lake.locator_epoch").Scan(&revision); err != nil || revision != 1 {
		t.Fatal(err, revision)
	}
	before, err := l.Resolve(ctx, "records", "a", 1, []string{"s0", "s1", "missing"})
	if err != nil || len(before) != 2 {
		t.Fatal(err, before)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, id := range []string{"s0", "s1"} {
		if _, err = tx.ExecContext(ctx, "DELETE FROM lake.records WHERE tenant='a' AND id=? AND location=?", id, before[id]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake.records VALUES ('a','s0','{"items":[{"label":"replacement","state":"ready"}]}',1000002)`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.locator_epoch SET revision=2"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err = l.Resolve(ctx, "records", "a", 2, []string{"s0"}); !errors.Is(err, authority.ErrLocatorUnavailable) {
		t.Fatal("incomplete revision admitted", err)
	}
	// Failure after closing prior mappings must roll back both history and marker.
	err = l.Advance(ctx, "records", "a", 1, 2, []authority.RecordLocation{{ID: "s0", Key: 1000002}, {ID: "s1", Key: 1000002}})
	if err == nil {
		t.Fatal("duplicate placement accepted")
	}
	if _, err = l.Resolve(ctx, "records", "a", 2, []string{"s0"}); !errors.Is(err, authority.ErrLocatorUnavailable) {
		t.Fatal("failed delta marked ready", err)
	}
	if err = l.Advance(ctx, "records", "a", 1, 2, []authority.RecordLocation{{ID: "s0", Key: 1000002}, {ID: "s1", Deleted: true}}); err != nil {
		t.Fatal(err)
	}
	if err = l.Advance(ctx, "records", "a", 1, 3, []authority.RecordLocation{{ID: "s0", Key: 1000003}}); !errors.Is(err, authority.ErrRevision) {
		t.Fatal("stale publisher accepted", err)
	}
	for _, v := range []int64{1, 2} {
		got, err := l.Resolve(ctx, "records", "a", v, []string{"s0", "s1", "missing"})
		if err != nil {
			t.Fatal(err)
		}
		if v == 1 {
			if len(got) != 2 || got["s0"] != before["s0"] || got["s1"] != before["s1"] {
				t.Fatal("old locator changed", got)
			}
		} else if len(got) != 1 || got["s0"] != 1000002 {
			t.Fatal("new locator wrong", got)
		}
		for id, key := range got {
			var actual, data string
			query := "SELECT id,data FROM lake.records WHERE tenant='a' AND location=?"
			if v == 1 {
				err = old.QueryRowContext(ctx, query, key).Scan(&actual, &data)
			} else {
				err = db.QueryRowContext(ctx, query, key).Scan(&actual, &data)
			}
			if err != nil || actual != id {
				t.Fatal("snapshot identity mismatch", err, actual, id)
			}
			if v == 2 && data != `{"items":[{"label":"replacement","state":"ready"}]}` {
				t.Fatal("replacement data mismatch", data)
			}
		}
	}
	if _, err = l.Resolve(ctx, "records", "other", 2, []string{"s0"}); !errors.Is(err, authority.ErrLocatorUnavailable) {
		t.Fatal("tenant leaked", err)
	}
	if _, err = authority.OpenLocator(ctx, pg, ns, binding+"/wrong"); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("wrong binding accepted", err)
	}
	// A callback that accidentally ignores a rejected page cannot publish coverage.
	err = l.Build(ctx, "records", "broken", 1, 1, func(emit func([]authority.RecordLocation) error) error {
		_ = emit([]authority.RecordLocation{{ID: "x", Key: -1}})
		return nil
	})
	if err == nil {
		t.Fatal("partial build accepted")
	}
	if _, err = l.Resolve(ctx, "records", "broken", 1, []string{"x"}); !errors.Is(err, authority.ErrLocatorUnavailable) {
		t.Fatal("partial build ready", err)
	}
	// Compaction changes physical files, not stored placement values. Both the
	// old pinned transaction and a fresh reader must still honor delete files.
	// max_compacted_files limits output groups, not input bytes. Also constrain
	// target size and row-group buffering; do not raise the engine memory limit.
	runSQL(t, ctx, db, "CALL lake.set_option('target_file_size','48MB',table_name=>'records')")
	runSQL(t, ctx, db, "CALL lake.set_option('parquet_row_group_size','2048',table_name=>'records')")
	merge, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer merge.Rollback()
	var schema, table string
	var processed, created int64
	err = merge.QueryRowContext(ctx, "CALL ducklake_merge_adjacent_files('lake','records',max_compacted_files=>1,max_file_size=>24000000)").Scan(&schema, &table, &processed, &created)
	if err != nil || schema != "main" || table != "records" || processed < 2 || created != 1 {
		t.Fatal("bounded compaction failed/no-op", err, processed, created)
	}
	if err = merge.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"s0", "s1"} {
		var actual string
		if err = old.QueryRowContext(ctx, "SELECT id FROM lake.records WHERE tenant='a' AND location=?", before[id]).Scan(&actual); err != nil || actual != id {
			t.Fatal("compaction broke pinned location", err, actual, id)
		}
		if err = db.QueryRowContext(ctx, "SELECT id FROM lake.records WHERE tenant='a' AND location=?", before[id]).Scan(&actual); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal("compaction resurrected old version", err, actual)
		}
	}
	var data string
	if err = db.QueryRowContext(ctx, "SELECT data FROM lake.records WHERE tenant='a' AND location=1000002 AND id='s0'").Scan(&data); err != nil || data != `{"items":[{"label":"replacement","state":"ready"}]}` {
		t.Fatal("compaction lost replacement", err, data)
	}
	var count, distinct, invalid int64
	if err = db.QueryRowContext(ctx, "SELECT count(*),count(DISTINCT location),count(*) FILTER (WHERE NOT (location BETWEEN 3 AND 1000000 OR location=1000002)) FROM lake.records WHERE tenant='a'").Scan(&count, &distinct, &invalid); err != nil || count != 999999 || distinct != 999999 || invalid != 0 {
		t.Fatal("compaction placement set mismatch", err, count, distinct, invalid)
	}
	scaleLog(t, "LOCATOR_COMPACTION", map[string]any{"pinned_old_rows": true, "no_resurrection": true, "replacement_exact": true, "files_processed": processed, "files_created": created, "placement_set_exact": true})
	scaleLog(t, "LOCATOR_LIFECYCLE", map[string]any{"old_snapshot": true, "replacement": true, "delete": true, "publication_gap_refused": true, "failed_delta_rollback": true, "stale_publisher_rejected": true, "wrong_binding_rejected": true, "partial_build_refused": true})
}

func locatorFiles(node map[string]any) (int, bool) {
	total, found := 0, false
	if extra, ok := node["extra_info"].(map[string]any); ok {
		if value, ok := extra["Total Files Read"]; ok {
			n, err := strconv.Atoi(fmt.Sprint(value))
			if err == nil {
				total += n
				found = true
			}
		}
	}
	children, _ := node["children"].([]any)
	for _, child := range children {
		if m, ok := child.(map[string]any); ok {
			n, f := locatorFiles(m)
			total += n
			found = found || f
		}
	}
	return total, found
}
