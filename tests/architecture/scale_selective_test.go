package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func selectiveCatalog(t *testing.T) (scaleCatalog, elementIndex) {
	c := joinRegressionCatalog(t)
	x := elementIndex{ID: "events_items", Source: "events", Table: "event_elements", Array: scalePath("items"), Anchor: scalePath("items", "*", "label"), Roots: []string{scalePath("account"), scalePath("owner")}, Children: []string{scalePath("items", "*", "label"), scalePath("items", "*", "state")}}
	return c, x
}

func TestSelectiveCompiler(t *testing.T) {
	c, x := selectiveCatalog(t)
	p := joinRegressionPlan()
	stmt, args, err := x.compileSelective(c, p, "tenant-secret")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stmt, "tenant-secret") || strings.Contains(stmt, "join_events") || len(args) < 4 || !strings.Contains(stmt, "bucket=") {
		t.Fatal(stmt, args)
	}
	p.Any[0].Where = []scaleCondition{{scalePath("items", "*", "state"), "ready"}}
	if _, _, err := x.compileSelective(c, p, "a"); err == nil {
		t.Fatal("unselective shape admitted")
	}
	p = joinRegressionPlan()
	p.Any[0].Field = scalePath("different")
	if _, _, err := x.compileSelective(c, p, "a"); err == nil {
		t.Fatal("unknown array admitted")
	}
	for _, value := range []string{"", "x", "item-42", "λ", "a' OR true--"} {
		if len(indexBucket(value)) != 1 {
			t.Fatal("invalid bucket")
		}
	}
	changed := x
	changed.Roots = append(append([]string{}, x.Roots...), scalePath("new"))
	if changed.fingerprint(c) == x.fingerprint(c) {
		t.Fatal("definition change not fingerprinted")
	}
	other := c
	other.Sources = append([]scaleSource{}, c.Sources...)
	other.Sources[0].Table = "another_source_table"
	if x.fingerprint(other) == x.fingerprint(c) {
		t.Fatal("physical source binding not fingerprinted")
	}
	// An unrelated/uncovered shape must not touch this index's epoch metadata.
	p = joinRegressionPlan()
	p.Any = []scaleAny{}
	if _, _, route, err := x.route(context.Background(), nil, c, p, "unregistered-tenant"); err != nil || route != "fallback_shape" {
		t.Fatal("shape fallback depends on unrelated metadata", route, err)
	}
	for _, ids := range [][]string{nil, {"duplicate", "duplicate"}, make([]string, 1025)} {
		if err := x.maintainBatch(context.Background(), nil, c, "a", ids); err == nil {
			t.Fatal("invalid batch reached database", len(ids))
		}
	}
}

func selectiveFixture(from, to int) string {
	good := `json_object('label','item-'||((i//6)%10000)::VARCHAR,'state','ready')`
	split := `json_array(json_object('label','item-'||((i//6)%10000)::VARCHAR,'state','other'),json_object('label','other-'||((i//6)%10000)::VARCHAR,'state','ready'))`
	noise := []string{}
	for k := 0; k < 16; k++ {
		noise = append(noise, fmt.Sprintf("sha256(i::VARCHAR||':%d')", k))
	}
	return fmt.Sprintf(`SELECT 'a' AS tenant,'s'||i::VARCHAR AS id,json_object('account','a'||(i%%4)::VARCHAR,'owner','u'||((i//4)%%25000)::VARCHAR,'payload',%s,'items',CASE i%%6 WHEN 0 THEN json_array(%s) WHEN 1 THEN json_array(%s,%s) WHEN 2 THEN %s WHEN 3 THEN NULL ELSE json_array() END)::VARCHAR AS data FROM range(%d,%d) t(i)`, strings.Join(noise, "||"), good, good, good, split, from, to)
}

func selectivePlan(variant int) scalePlan {
	p := joinRegressionPlan()
	p.Where = []scaleCondition{}
	p.Any[0].Where[0].Equals = "item-42"
	if variant == 0 {
		p.Operation = "record_count"
		p.Relationship = ""
	}
	if variant == 2 {
		p.Where = []scaleCondition{{scalePath("account"), "a0"}}
	}
	if variant == 3 {
		p.Operation = "record_count"
		p.Relationship = ""
		p.Any = []scaleAny{{Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "item-42"}}}, {Field: scalePath("items"), Where: []scaleCondition{{scalePath("items", "*", "label"), "other-42"}}}}
	}
	return p
}

func selectiveOracle(n, variant int, mutations map[int]string) int64 {
	count := int64(0)
	keys := map[int]bool{}
	for i := 0; i < n; i++ {
		match := ((i/6)%10000) == 42 && (i%6 < 2)
		if variant == 3 {
			match = ((i/6)%10000) == 42 && i%6 == 2
		}
		account := i % 4
		owner := (i / 4) % 25000
		switch mutations[i] {
		case "deleted", "empty":
			match = false
		case "match":
			match = variant != 3
			account = 0
			owner = 7
		case "split":
			match = variant == 3
		}
		if variant == 2 && account != 0 {
			match = false
		}
		if match {
			count++
			keys[owner*4+account] = true
		}
	}
	if variant == 1 || variant == 2 {
		return int64(len(keys))
	}
	return count
}

func selectiveQuery(ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex, p scalePlan, indexed bool) (int64, string, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, "", err
	}
	defer tx.Rollback()
	stmt, args, err := c.compile(p, "a", true)
	route := "typed"
	if indexed {
		stmt, args, route, err = x.route(ctx, tx, c, p, "a")
	}
	if err != nil {
		return 0, route, err
	}
	var got int64
	err = tx.QueryRowContext(ctx, stmt, args...).Scan(&got)
	return got, route, err
}

func TestScaleSelective(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SCALE_SELECTIVE") != "1" {
		t.Skip("explicit selective access-path qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("selective_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	c, x := selectiveCatalog(t)
	for _, stmt := range []string{
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',0)",
		"CREATE TABLE lake.raw_events(tenant VARCHAR,id VARCHAR,data VARCHAR)",
		`CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_payload VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[])`,
		`CREATE TABLE lake.join_people AS SELECT 'a' AS tenant,'t'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100000) t(i)`,
	} {
		runSQL(t, ctx, db, stmt)
	}
	if err := x.create(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	previous := 0
	inferredSpec := ""
	for _, n := range []int{100000, 1000000} {
		for start := previous; start < n; start += 20000 {
			runSQL(t, ctx, db, "CREATE OR REPLACE TEMP TABLE ingest AS "+selectiveFixture(start, min(start+20000, n)))
			if start == 0 {
				c.Sources[0] = scaleInfer(t, ctx, db, "events", "join_events")
			}
			// Use the inferred shape for transformation, rejecting any fixture drift.
			spec := scaleStructure(t, ctx, db)
			if inferredSpec == "" {
				inferredSpec = spec
			} else if spec != inferredSpec {
				t.Fatal("schema drift requires new typed coverage")
			}
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, stmt := range []string{"INSERT INTO lake.raw_events SELECT * FROM ingest", "INSERT INTO lake.join_events SELECT tenant,id,doc.account,doc.owner,doc.payload,doc.items FROM (SELECT tenant,id,json_transform(data," + quote(spec) + ") AS doc FROM ingest)", "UPDATE lake.source_epochs SET revision=revision+1 WHERE source='events' AND tenant='a'"} {
				if _, err := tx.ExecContext(ctx, stmt); err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		started := time.Now()
		if err := x.rebuild(ctx, db, c, "a"); err != nil {
			t.Fatal(err)
		}
		var elementRows int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements").Scan(&elementRows); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "SELECTIVE_BUILD", map[string]any{"binding": binding, "source_records": n, "target_records": 100000, "element_rows": elementRows, "build_and_count_ms": time.Since(started).Milliseconds()})
		var bucketRows, rawBytes int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements WHERE tenant='a' AND bucket=?", indexBucket("item-42")).Scan(&bucketRows); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT sum(octet_length(encode(data))) FROM lake.raw_events").Scan(&rawBytes); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "SELECTIVE_SIZE", map[string]any{"source_records": n, "raw_logical_bytes": rawBytes, "selected_bucket_element_rows": bucketRows, "total_element_rows": elementRows})
		storage, err := postgres(t).QueryContext(ctx, "SELECT t.table_name,sum(f.file_size_bytes),count(*) FROM "+binding+".ducklake_data_file f JOIN "+binding+".ducklake_table t ON f.table_id=t.table_id WHERE f.end_snapshot IS NULL AND t.end_snapshot IS NULL GROUP BY t.table_name ORDER BY t.table_name")
		if err != nil {
			t.Fatal(err)
		}
		for storage.Next() {
			var table string
			var bytes, files int64
			if err := storage.Scan(&table, &bytes, &files); err != nil {
				t.Fatal(err)
			}
			scaleLog(t, "SELECTIVE_STORAGE", map[string]any{"source_records": n, "table": table, "active_registered_bytes": bytes, "active_files": files})
		}
		err = storage.Err()
		storage.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, indexed := range []bool{false, true} {
			reader := openLake(t, ctx, binding, false)
			for v := 0; v < 4; v++ {
				p := selectivePlan(v)
				path := fmt.Sprintf("/tmp/selective-%d-%t-%d.json", n, indexed, v)
				runSQL(t, ctx, reader, "SET enable_profiling='json'")
				runSQL(t, ctx, reader, "SET profiling_output="+quote(path))
				start := time.Now()
				got, route, err := selectiveQuery(ctx, reader, c, x, p, indexed)
				elapsed := time.Since(start)
				runSQL(t, ctx, reader, "PRAGMA disable_profiling")
				expected := selectiveOracle(n, v, nil)
				if err != nil || got != expected || indexed && route != "element_index" {
					t.Fatal("selective mismatch", v, got, expected, route, err)
				}
				profile := map[string]any{}
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(raw, &profile); err != nil {
					t.Fatal(err)
				}
				scans := []any{}
				var walk func(map[string]any)
				walk = func(node map[string]any) {
					if node["operator_name"] == "DUCKLAKE_SCAN" {
						scans = append(scans, map[string]any{"rows_scanned": node["operator_rows_scanned"], "details": node["extra_info"]})
					}
					children, _ := node["children"].([]any)
					for _, ch := range children {
						if node, ok := ch.(map[string]any); ok {
							walk(node)
						}
					}
				}
				walk(profile)
				scaleLog(t, "SELECTIVE_QUERY", map[string]any{"source_records": n, "variant": v, "route": route, "count": got, "expected": expected, "elapsed_us": elapsed.Microseconds(), "engine_bytes_read": profile["total_bytes_read"], "scans": scans})
			}
			reader.Close()
		}
		previous = n
	}
	// The fixture loader is finished. Do not carry its final 20,000 wide raw
	// documents in a resident temporary table throughout the mixed workload.
	runSQL(t, ctx, db, "DROP TABLE ingest")
	if os.Getenv("ARCHITECTURE_SELECTIVE_MIXED") == "1" {
		selectiveCoverageRegression(t, ctx, db, c, x, previous)
		if os.Getenv("ARCHITECTURE_SELECTIVE_ROUTING") == "1" {
			selectiveDeltaPlans(t, ctx, db, c, x)
		}
		selectiveMixed(t, ctx, db, binding, c, x, previous)
	} else {
		selectiveLoad(t, ctx, binding, c, x, previous)
	}
	selectiveMutationChecks(t, ctx, db, binding, c, x, previous)
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "SELECTIVE_COMPLETE", map[string]any{"binding": binding, "source_records": previous, "peak_cgroup_bytes": strings.TrimSpace(string(peak)), "production_api": false, "automatic_index_selection": false})
}

func selectiveLoad(t *testing.T, ctx context.Context, binding string, c scaleCatalog, x elementIndex, n int) {
	t.Helper()
	expected := []int64{}
	for v := 0; v < 4; v++ {
		expected = append(expected, selectiveOracle(n, v, nil))
	}
	for _, indexed := range []bool{false, true} {
		readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
		for _, r := range readers {
			for v := 0; v < 4; v++ {
				got, _, err := selectiveQuery(ctx, r, c, x, selectivePlan(v), indexed)
				if err != nil || got != expected[v] {
					t.Fatal("load warmup", got, err)
				}
			}
		}
		type request struct {
			at time.Time
			v  int
		}
		type result struct {
			elapsed time.Duration
			err     error
		}
		for _, rate := range []int{50, 100} {
			queue := make(chan request, 8)
			results := make(chan result, rate*10)
			var wg sync.WaitGroup
			for _, r := range readers {
				wg.Add(1)
				go func(r *sql.DB) {
					defer wg.Done()
					for q := range queue {
						qctx, cancel := context.WithDeadline(ctx, q.at.Add(10*time.Second))
						got, route, err := selectiveQuery(qctx, r, c, x, selectivePlan(q.v), indexed)
						cancel()
						if err == nil && (got != expected[q.v] || indexed && route != "element_index") {
							err = fmt.Errorf("load answer/route mismatch: %d %s", got, route)
						}
						results <- result{time.Since(q.at), err}
					}
				}(r)
			}
			cpu := capacityCPU()
			start := time.Now()
			rejected := 0
			ticker := time.NewTicker(time.Second / time.Duration(rate))
			for i := 0; i < rate*10; i++ {
				select {
				case at := <-ticker.C:
					select {
					case queue <- request{at, i % 4}:
					default:
						rejected++
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			ticker.Stop()
			offer := time.Since(start)
			close(queue)
			wg.Wait()
			elapsed := time.Since(start)
			close(results)
			latencies := []time.Duration{}
			failures := 0
			for r := range results {
				latencies = append(latencies, r.elapsed)
				if r.err != nil {
					failures++
					t.Log(r.err)
				}
			}
			scaleLog(t, "SELECTIVE_LOAD", map[string]any{"indexed": indexed, "source_records": n, "readers": 2, "offered_rate": rate, "offered": rate * 10, "completed": len(latencies), "rejected": rejected, "failures": failures, "p95_us": capacityPercentile(latencies, 95), "offer_ms": offer.Milliseconds(), "drain_ms": elapsed.Milliseconds(), "cpu_usec": capacityCPU()["usage_usec"] - cpu["usage_usec"], "concurrent_writer": false})
			if failures != 0 || len(latencies) == 0 {
				t.Fatal("selective load correctness failed", failures)
			}
		}
		for _, r := range readers {
			r.Close()
		}
	}
}

func selectiveMutationChecks(t *testing.T, ctx context.Context, db *sql.DB, binding string, c scaleCatalog, x elementIndex, n int) {
	t.Helper()
	mutations := map[int]string{}
	check := func(route string) {
		for v := 0; v < 4; v++ {
			got, r, err := selectiveQuery(ctx, db, c, x, selectivePlan(v), true)
			if err != nil || got != selectiveOracle(n, v, mutations) || r != route {
				t.Fatal("mutation check", v, got, r, err)
			}
		}
	}
	mutate := func(id int, kind string, maintain, commit bool) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		key := fmt.Sprintf("s%d", id)
		for _, table := range []string{"raw_events", "join_events"} {
			if _, err := tx.ExecContext(ctx, "DELETE FROM lake."+table+" WHERE tenant='a' AND id=?", key); err != nil {
				return err
			}
		}
		if kind != "deleted" {
			items := `[]`
			if kind == "match" {
				items = `[{"label":"item-42","state":"ready"},{"label":"item-42","state":"ready"}]`
			}
			raw := `{"account":"a0","owner":"u7","payload":"replacement","items":` + items + `}`
			if _, err := tx.ExecContext(ctx, "INSERT INTO lake.raw_events VALUES ('a',?,?)", key, raw); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO lake.join_events SELECT 'a',?, 'a0','u7','replacement',json_transform(?, '[{"label":"VARCHAR","state":"VARCHAR"}]')`, key, items); err != nil {
				return err
			}
		}
		if maintain {
			err = x.maintain(ctx, tx, c, "a", key)
		} else {
			_, err = tx.ExecContext(ctx, "UPDATE lake.source_epochs SET revision=revision+1 WHERE source='events' AND tenant='a'")
		}
		if err != nil {
			return err
		}
		if commit {
			return tx.Commit()
		}
		return nil
	}
	// A reader that selected the old index must retain that snapshot after a
	// writer commits replacement + index delta + epoch together.
	pinnedDB := openLake(t, ctx, binding, false)
	pinned, err := pinnedDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, args, route, err := x.route(ctx, pinned, c, selectivePlan(0), "a")
	if err != nil || route != "element_index" {
		t.Fatal(err, route)
	}
	old := selectiveOracle(n, 0, mutations)
	if err := mutate(252, "empty", true, true); err != nil {
		t.Fatal(err)
	}
	mutations[252] = "empty"
	var got int64
	if err := pinned.QueryRowContext(ctx, stmt, args...).Scan(&got); err != nil || got != old {
		t.Fatal("pinned index snapshot changed", got, old, err)
	}
	pinned.Rollback()
	pinnedDB.Close()
	check("element_index")
	if err := mutate(253, "deleted", true, true); err != nil {
		t.Fatal(err)
	}
	mutations[253] = "deleted"
	check("element_index")
	if err := mutate(1, "match", true, false); err != nil {
		t.Fatal(err)
	}
	check("element_index") // rollback must publish neither data nor coverage.
	if err := mutate(1, "match", false, true); err != nil {
		t.Fatal(err)
	}
	mutations[1] = "match"
	check("fallback_coverage")
	if err := mutate(2, "match", true, true); err != nil {
		t.Fatal(err)
	}
	mutations[2] = "match"
	check("fallback_coverage") // delta must not repair a stale index.
	if err := x.rebuild(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	check("element_index")
	runSQL(t, ctx, db, "UPDATE lake.index_coverage SET complete=false")
	runSQL(t, ctx, db, "DELETE FROM lake.event_elements WHERE tenant='a'")
	check("fallback_coverage")
	if err := x.rebuild(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, db, "UPDATE lake.index_coverage SET complete=true,fingerprint='wrong'")
	check("fallback_coverage")
	if _, err := db.ExecContext(ctx, "UPDATE lake.index_coverage SET fingerprint=?", x.fingerprint(c)); err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, db, "INSERT INTO lake.index_coverage SELECT * FROM lake.index_coverage")
	check("fallback_coverage")
	if err := x.rebuild(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	p := selectivePlan(0)
	p.Any[0].Where = []scaleCondition{{scalePath("items", "*", "state"), "ready"}}
	a, _, err := selectiveQuery(ctx, db, c, x, p, false)
	if err != nil {
		t.Fatal(err)
	}
	b, r, err := selectiveQuery(ctx, db, c, x, p, true)
	if err != nil || a != b || r != "fallback_shape" {
		t.Fatal("shape fallback changed answer", a, b, r, err)
	}
	p = selectivePlan(0)
	p.Any = []scaleAny{}
	a, _, err = selectiveQuery(ctx, db, c, x, p, false)
	if err != nil {
		t.Fatal(err)
	}
	b, r, err = selectiveQuery(ctx, db, c, x, p, true)
	if err != nil || a != b || r != "fallback_shape" {
		t.Fatal("array-free fallback lost records", a, b, r, err)
	}
	// Colliding parent and relationship IDs in another tenant must remain isolated.
	bt, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"INSERT INTO lake.source_epochs VALUES ('events','b',1)",
		`INSERT INTO lake.join_events VALUES ('b','s252','a0','u7','other tenant',[{'label':'item-42','state':'ready'}]),('b','null','a0','u7','other tenant',NULL),('b','empty','a0','u7','other tenant',[])`,
		`INSERT INTO lake.raw_events SELECT tenant,id,json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR FROM lake.join_events WHERE tenant='b'`,
		`INSERT INTO lake.join_people VALUES ('b','t28','a0','u7')`,
	} {
		if _, err := bt.ExecContext(ctx, stmt); err != nil {
			bt.Rollback()
			t.Fatal(err)
		}
	}
	if err := bt.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := x.rebuild(ctx, db, c, "b"); err != nil {
		t.Fatal(err)
	}
	for v := 0; v < 2; v++ {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		stmt, args, route, err := x.route(ctx, tx, c, selectivePlan(v), "b")
		var got int64
		if err == nil {
			err = tx.QueryRowContext(ctx, stmt, args...).Scan(&got)
		}
		tx.Rollback()
		if err != nil || got != 1 || route != "element_index" {
			t.Fatal("tenant index isolation failed", got, route, err)
		}
	}
	check("element_index")
	// Concurrent readers and delta maintenance; compare index vs typed within
	// each transaction so expected results cannot race publication.
	readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
	var wg sync.WaitGroup
	errors := make(chan error, 3)
	for _, reader := range readers {
		wg.Add(1)
		go func(reader *sql.DB) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				tx, err := reader.BeginTx(ctx, nil)
				if err != nil {
					errors <- err
					return
				}
				p := selectivePlan(i % 4)
				q, args, route, err := x.route(ctx, tx, c, p, "a")
				var a, b int64
				if err == nil {
					err = tx.QueryRowContext(ctx, q, args...).Scan(&a)
				}
				q, args, e := c.compile(p, "a", true)
				if err == nil {
					err = e
				}
				if err == nil {
					err = tx.QueryRowContext(ctx, q, args...).Scan(&b)
				}
				tx.Rollback()
				if err != nil || a != b || route != "element_index" {
					errors <- fmt.Errorf("concurrent index mismatch %d/%d %s %v", a, b, route, err)
					return
				}
			}
		}(reader)
	}
	for i := 10; i < 20; i++ {
		if err := mutate(i, "match", true, true); err != nil {
			t.Fatal(err)
		}
		mutations[i] = "match"
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		t.Fatal(err)
	}
	for _, r := range readers {
		r.Close()
	}
	check("element_index")
	// Verify Go bucket hashing agrees with engine hashing for escaped/unicode values.
	for _, value := range []string{"", "λ", "item-42", "a' OR true--"} {
		var bucket string
		if err := db.QueryRowContext(ctx, "SELECT substr(sha256(?),1,1)", value).Scan(&bucket); err != nil || bucket != indexBucket(value) {
			t.Fatal("bucket mismatch", err)
		}
	}
	scaleLog(t, "SELECTIVE_MUTATIONS", map[string]any{"pinned_snapshot": true, "replacement_delete_rollback": true, "stale_partial_wrong_definition_duplicate_coverage_fallback": true, "uncovered_shape_fallback": true, "tenant_collision_isolation": true, "no_array_predicate_fallback": true, "concurrent_comparisons": 80, "concurrent_mutations": 10})
}
