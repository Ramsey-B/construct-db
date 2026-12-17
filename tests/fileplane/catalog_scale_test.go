package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Metadata lifecycle fixture in its own freshly empty domain. These synthetic
// states exercise fencing/reclamation only; they are not claimed as raw ingestion.
func qualifyCatalogPruning(l *live) {
	p, ctx := l.p, l.ctx
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	_, err := p.CreateCollectionDomain(ctx, ns, []string{"probe"}, 1)
	l.must(err)
	scope := jsonprofile.Collection{TenantID: "probe", CollectionID: "metadata-only"}
	key := catalogHash(scope.TenantID, scope.CollectionID)
	invalidate := func(prefix string) {
		tx, e := p.DB.BeginTx(ctx, nil)
		l.must(e)
		defer tx.Rollback()
		var epoch int64
		l.must(tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
		l.must(invalidateCatalog(ctx, tx, ns, []catalogTarget{{scope, prefix}}))
		l.must(tx.Commit())
	}
	state := func(prefix, body string) *jsonprofile.Evidence {
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: routeSlice(scope.TenantID, prefix), Snapshot: "metadata-lifecycle-fixture"}, catalogLimits())
		l.must(e)
		if body != "" {
			e = prof.Observe([]byte(body))
			if e != nil && !errors.Is(e, jsonprofile.ErrIncomplete) {
				l.must(e)
			}
		}
		out, e := prof.Evidence(prefix)
		l.must(e)
		return out
	}
	attempt := func(prefix string, e *jsonprofile.Evidence) *catalogAttempt {
		a := &catalogAttempt{Namespace: ns, Key: key, Prefix: prefix, Scope: scope, Status: "ready", Evidence: e}
		l.must(p.DB.QueryRowContext(ctx, `SELECT n.generation,n.incarnation::text,r.version FROM qualification.file_catalog_nodes n JOIN qualification.file_routing_domains r USING(namespace) WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix=$3`, ns, key, prefix).Scan(&a.Generation, &a.Incarnation, &a.RouteVersion))
		return a
	}
	count := func(prefix string) int {
		var n int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND collection_key=$2 AND prefix=$3`, ns, key, prefix).Scan(&n))
		return n
	}
	invalidate("a")
	old := attempt("a", state("a", ""))
	l.must(p.catalogFinish(ctx, old))
	if count("a") != 0 || count("") != 1 {
		l.t.Fatal("empty finish did not prune only child")
	}
	invalidate("a")
	fresh := attempt("a", state("a", `{"new":true}`))
	if old.Generation != fresh.Generation || old.Incarnation == fresh.Incarnation {
		l.t.Fatal("ABA fixture must reuse generation with different incarnation")
	}
	if err = p.catalogFinish(ctx, old); !errors.Is(err, ErrCatalogStale) {
		l.t.Fatal("old publisher survived node recreation", err)
	}
	l.must(p.catalogFinish(ctx, fresh))
	tx, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	var epoch int64
	l.must(tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
	l.must(deleteEmptyCatalogNode(ctx, tx, old))
	l.must(tx.Commit())
	if count("a") != 1 {
		l.t.Fatal("old empty proof deleted recreated nonempty node")
	}
	l.check("node_incarnation_fences_stale_publication_and_pruning_after_delete_recreate")
	// Simulate a ready empty checkpoint persisted by the previous implementation.
	invalidate("b")
	empty := state("b", "")
	public, e := json.Marshal(empty.Summary())
	l.must(e)
	private, e := empty.EncodePrivate()
	l.must(e)
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET status='ready',summary=$4,merge_state=$5 WHERE namespace=$1 AND collection_key=$2 AND prefix=$3`, ns, key, "b", public, private)
	l.must(err)
	worked, err := p.catalogPruneStep(ctx, ns)
	l.must(err)
	if !worked || count("b") != 0 || count("a") != 1 || count("") != 1 {
		l.t.Fatal("legacy empty checkpoint reclamation")
	}
	invalidate("c")
	l.must(p.catalogFinish(ctx, attempt("c", state("c", `{"x":1,"x":2}`))))
	worked, err = p.catalogPruneStep(ctx, ns)
	l.must(err)
	if worked || count("c") != 1 {
		l.t.Fatal("incomplete evidence pruned as empty")
	}
	l.check("indexed_legacy_empty_pruning_retains_roots_nonempty_and_incomplete_nodes")
}

// Temporary metadata-only tables, using the real catalog column/index layouts.
// Measures read/update access paths as unrelated collections grow, not raw-data
// ingestion, durability/WAL throughput, planner accuracy or production capacity.
func measureCatalogIndex(l *live, report map[string]any) {
	conn, err := l.p.DB.Conn(l.ctx)
	l.must(err)
	defer conn.Close()
	_, err = conn.ExecContext(l.ctx, `CREATE TEMP TABLE catalog_collection_cost (LIKE qualification.file_catalog_collections INCLUDING ALL); CREATE TEMP TABLE catalog_node_cost (LIKE qualification.file_catalog_nodes INCLUDING ALL)`)
	l.must(err)
	defer conn.ExecContext(context.Background(), `DROP TABLE pg_temp.catalog_node_cost,pg_temp.catalog_collection_cost`)
	var out []map[string]any
	defer func() { report["catalog_index_component"] = out }()
	invalidateSQL := strings.NewReplacer("qualification.file_catalog_nodes", "pg_temp.catalog_node_cost", "qualification.file_catalog_collections", "pg_temp.catalog_collection_cost").Replace(catalogInvalidateNodesSQL) + " RETURNING prefix"
	previous := 0
	previousPrefixes := 0
	for _, stage := range []struct {
		collections, prefixes int
	}{{1000, 0}, {10000, 0}, {100000, 0}, {100000, 1000}, {100000, 10000}, {100000, 100000}} {
		n := stage.collections
		_, err = conn.ExecContext(l.ctx, `INSERT INTO pg_temp.catalog_collection_cost(namespace,collection_key,tenant_key,tenant,collection) SELECT 'probe',encode(sha256(convert_to('collection-'||g::text,'UTF8')),'hex'),$3,'tenant','collection-'||g::text FROM generate_series($1::integer,$2::integer) g`, previous, n-1, routeHash("tenant"))
		l.must(err)
		_, err = conn.ExecContext(l.ctx, `INSERT INTO pg_temp.catalog_node_cost(namespace,collection_key,tenant_key,prefix,status,summary) SELECT 'probe',encode(sha256(convert_to('collection-'||g::text,'UTF8')),'hex'),$3,'','ready','{"fixture":true}'::jsonb FROM generate_series($1::integer,$2::integer) g`, previous, n-1, routeHash("tenant"))
		l.must(err)
		if previous == 0 {
			_, err = conn.ExecContext(l.ctx, `INSERT INTO pg_temp.catalog_node_cost(namespace,collection_key,tenant_key,prefix,status,summary) SELECT 'probe',$1,$2,p,'ready','{"fixture":true}'::jsonb FROM unnest(ARRAY['a','ab']) p`, routeHash("collection-0"), routeHash("tenant"))
			l.must(err)
		}
		// The second axis adds deep nodes to the selected collection itself.
		// These are synthetic index rows, not a valid populated routing tree.
		if stage.prefixes > previousPrefixes {
			_, err = conn.ExecContext(l.ctx, `INSERT INTO pg_temp.catalog_node_cost(namespace,collection_key,tenant_key,prefix,status,summary) SELECT 'probe',$1,$2,lpad(to_hex(g),6,'0'),'ready','{"fixture":true}'::jsonb FROM generate_series($3::integer,$4::integer) g`, routeHash("collection-0"), routeHash("tenant"), previousPrefixes, stage.prefixes-1)
			l.must(err)
		}
		_, err = conn.ExecContext(l.ctx, `ANALYZE pg_temp.catalog_collection_cost; ANALYZE pg_temp.catalog_node_cost`)
		l.must(err)
		var bytes int64
		l.must(conn.QueryRowContext(l.ctx, `SELECT pg_total_relation_size('pg_temp.catalog_collection_cost')+pg_total_relation_size('pg_temp.catalog_node_cost')`).Scan(&bytes))
		probe := map[string]any{"collections": n, "nodes": n + 2 + stage.prefixes, "selected_collection_extra_nodes": stage.prefixes, "metadata_table_total_bytes": bytes, "raw_payload_present": false}
		out = append(out, probe) // Preserve partial plans even if a gate fails.
		var keys []string
		for i := 0; i < 4; i++ {
			keys = append(keys, routeHash(fmt.Sprintf("collection-%d", i)))
		}
		queries := []struct {
			name, sql string
			args      []any
			rows      float64
		}{
			{"four_roots", `SELECT c.collection_key,c.tenant,c.collection,n.generation,n.status,n.reason,n.summary FROM pg_temp.catalog_collection_cost c JOIN pg_temp.catalog_node_cost n USING(namespace,collection_key) WHERE c.namespace='probe' AND c.collection_key=ANY($1::text[]) AND n.prefix=''`, []any{keys}, 4},
			{"immediate_children", `SELECT prefix,status,merge_state FROM pg_temp.catalog_node_cost WHERE namespace='probe' AND collection_key=$1 AND prefix=ANY($2::text[])`, []any{keys[0], []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"}}, 1},
			{"invalidate_three_nodes", invalidateSQL, []any{"probe", []string{keys[0], keys[0], keys[0]}, []string{"", "a", "ab"}}, 3},
			// Retain the original simplified UPDATE as a negative comparison.
			// Under skew PostgreSQL may scan the whole table. It is deliberately
			// not the runtime invalidation statement or a passing scale claim.
			{"filtered_update_control", `UPDATE pg_temp.catalog_node_cost SET generation=generation+1,status='pending',summary=NULL WHERE namespace='probe' AND collection_key=$1 AND prefix=ANY(ARRAY['','a','ab']) RETURNING prefix`, []any{keys[0]}, 3},
		}
		for _, q := range queries {
			var b []byte
			l.must(conn.QueryRowContext(l.ctx, `EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) `+q.sql, q.args...).Scan(&b))
			var plans []struct {
				Plan map[string]any `json:"Plan"`
			}
			l.must(json.Unmarshal(b, &plans))
			if len(plans) == 1 {
				probe[q.name] = plans[0].Plan
			}
			if len(plans) != 1 || plans[0].Plan["Actual Rows"] != q.rows {
				l.t.Fatal("catalog component oracle", q.name, string(b))
			}
			if q.name != "filtered_update_control" {
				checkCatalogIndexPlan(l, q.name, plans[0].Plan)
			}
		}
		// Restore fixed answers after EXPLAIN ANALYZE's real update. This is a
		// read/update index experiment, not generation-dependent response timing.
		for _, prefix := range []string{"", "a", "ab"} {
			_, err = conn.ExecContext(l.ctx, `UPDATE pg_temp.catalog_node_cost SET status='ready',summary='{"fixture":true}'::jsonb WHERE namespace='probe' AND collection_key=$1 AND prefix=$2`, keys[0], prefix)
			l.must(err)
		}
		var rows int
		l.must(conn.QueryRowContext(l.ctx, `SELECT count(*) FROM pg_temp.catalog_node_cost WHERE namespace='probe' AND collection_key=ANY($1::text[]) AND prefix='' AND summary='{"fixture":true}'::jsonb`, keys).Scan(&rows))
		if rows != 4 {
			l.t.Fatal("fixed catalog answer changed with unrelated growth")
		}
		previous = n
		previousPrefixes = stage.prefixes
	}
	l.check("catalog_read_and_update_index_work_measured_with_1k_10k_100k_unrelated_collections")
	l.check("catalog_read_and_update_index_work_bounded_with_1k_10k_100k_selected_collection_nodes")
}

// Access-path regression gates, not a latency or throughput qualification.
// Count buffers at the root only: parent plans include their children's totals.
func checkCatalogIndexPlan(l *live, name string, plan map[string]any) {
	var buffers float64
	for _, key := range []string{"Local Hit Blocks", "Local Read Blocks", "Shared Hit Blocks", "Shared Read Blocks"} {
		if v, ok := plan[key].(float64); ok {
			buffers += v
		}
	}
	if buffers > 512 {
		l.t.Fatalf("catalog %s touched %.0f buffers, exceeds component bound 512: %s", name, buffers, mustJSON(plan))
	}
	var visit func(map[string]any)
	visit = func(p map[string]any) {
		if p["Node Type"] == "Seq Scan" {
			l.t.Fatalf("catalog %s scanned the metadata table: %s", name, mustJSON(plan))
		}
		for _, key := range []string{"Actual Rows", "Rows Removed by Filter", "Rows Removed by Index Recheck"} {
			if v, ok := p[key].(float64); ok && v > 64 {
				l.t.Fatalf("catalog %s unbounded row work (%s=%.0f): %s", name, key, v, mustJSON(plan))
			}
		}
		if children, ok := p["Plans"].([]any); ok {
			for _, child := range children {
				visit(child.(map[string]any))
			}
		}
	}
	visit(plan)
}
