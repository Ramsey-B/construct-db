package collectionhost

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Actual host, HTTP writes/meaning, inferred fields, autonomous derived indexes,
// protected bucket lookups and ordinary compilers. No injected capabilities.
func testPreparedJoinHTTP(t *testing.T, ctx context.Context, base string, control *sql.DB, c Config, meter *postingReadMeter) {
	t.Helper()
	catchup := os.Getenv("PREPARED_MEMBERSHIP_CATCHUP_TEST") == "1"
	startedIngest := time.Now()
	executor := "duckdb"
	if c.TrinoQueries {
		executor = "trino"
	}
	call := func(method, path string, body any, op string) []byte {
		t.Helper()
		wire, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		if raw, ok := body.(string); ok {
			wire = []byte(raw)
		}
		if body == nil {
			wire = nil
		}
		req, err := http.NewRequestWithContext(ctx, method, base+"/v2/"+path, strings.NewReader(string(wire)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Content-Type", "application/json")
		if op != "" {
			req.Header.Set("Idempotency-Key", op)
		}
		resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		wire, err = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		// The after-token explicitly asks whether asynchronous writes are
		// visible. A schema 409 is a retryable readiness observation, not a
		// query result. Actual query errors are never accepted below.
		pending := resp.StatusCode == http.StatusConflict && strings.HasSuffix(path, "/schema")
		if err != nil || !pending && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
			t.Fatal(method, path, resp.StatusCode, string(wire), err)
		}
		return wire
	}
	if os.Getenv("PREPARED_FIELD_EXPANSION_TEST") == "1" {
		testPreparedFieldExpansion(t, ctx, control, c, call)
		return
	}
	const chosen = `{"label":"chosen","cost":7,"links":[{"principal":"u1","realm":"r1","enabled":true},{"principal":"u2","realm":"r2","enabled":false}]}`
	data := map[string]map[string]string{
		"items":  {"one": chosen, "wrong-tuple": `{"label":"chosen","cost":90,"links":[{"principal":"u1","realm":"r2","enabled":true}]}`, "other": `{"label":"other","cost":100,"links":[{"principal":"u1","realm":"r1","enabled":true}]}`},
		"owners": {"one": `{"id":"u1","realm":"r1","team":"g1"}`, "two": `{"id":"u2","realm":"r2","team":"g2"}`},
		"groups": {"one": `{"code":"g1","active":true}`, "two": `{"code":"g2","active":false}`},
	}
	var versions []collectionapi.CollectionVersion
	fields := map[string]map[string]string{}
	generations := map[string]int64{}
	for _, col := range []string{"items", "owners", "groups"} {
		var after []collectionapi.After
		for id, raw := range data[col] {
			var op struct {
				ID string `json:"operation_id"`
			}
			wire := call("POST", "collections/"+col+"/records/"+id+"/operations", nil, "")
			if json.Unmarshal(wire, &op) != nil || op.ID == "" {
				t.Fatal("operation", string(wire))
			}
			call("PUT", "collections/"+col+"/records/"+id, raw, op.ID)
			after = append(after, collectionapi.After{RecordID: id, OperationID: op.ID})
			if os.Getenv("PREPARED_MAINTENANCE_TEST") == "1" || catchup {
				// Separate committed writes create real file debt. Batched writes
				// may legitimately produce one file and cannot test a rewrite.
				for {
					wire := call("GET", "collections/"+col+"/records/"+id+"/operations/"+op.ID, nil, "")
					var receipt collectionapi.Receipt
					if json.Unmarshal(wire, &receipt) != nil {
						t.Fatal(string(wire))
					}
					if receipt.Published {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(50 * time.Millisecond):
					}
				}
			}
		}
		var schema collectionapi.Schema
		for {
			wire := call("POST", "collections/"+col+"/schema", map[string]any{"after": after}, "")
			if json.Unmarshal(wire, &schema) != nil {
				t.Fatal(string(wire))
			}
			if schema.Complete && schema.State == "ready" {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		versions = append(versions, collectionapi.CollectionVersion{Collection: col, Generation: schema.Generation})
		generations[col] = schema.Generation
		var page collectionapi.FieldPage
		wire := call("POST", "collections/"+col+"/fields/search", collectionapi.FieldSearch{Generation: schema.Generation, Limit: 64}, "")
		if json.Unmarshal(wire, &page) != nil {
			t.Fatal(string(wire))
		}
		fields[col] = map[string]string{}
		for _, f := range page.Fields {
			fields[col][f.Path] = f.ID
		}
	}
	for {
		var ready int
		err := control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_work w
JOIN lake_admission.collections c USING(namespace,scope)
JOIN lake_admission.projection_artifacts d USING(namespace,scope)
JOIN lake_admission.projection_artifact_objects o ON o.namespace=d.namespace AND o.location=d.location
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection IN ('items','owners','groups')
AND w.completed=w.requested AND w.coverage_status='complete'
AND w.source_table_uuid=d.table_uuid AND w.source_snapshot=d.snapshot_id::text
AND w.posting_snapshot IS NOT NULL AND ($3='duckdb' OR o.native_binding->>'ready'='true')
AND (NOT $4 OR NOT EXISTS(SELECT 1 FROM lake_admission.membership_projection_work m
 WHERE m.namespace=c.namespace AND m.tenant=c.tenant AND m.requested>m.completed))`, c.Warehouse, c.Tenant, executor, os.Getenv("PREPARED_MAINTENANCE_TEST") == "1" && !catchup).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("join publication", ready, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if catchup {
		var pending bool
		if err := control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)`, c.Warehouse, c.Tenant).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		t.Logf("membership_catchup query_ready_ms=%d pending_at_readiness=%t tenant=%s warehouse=%s", time.Since(startedIngest).Milliseconds(), pending, c.Tenant, c.Warehouse)
	}
	field := func(col, path string) string {
		t.Helper()
		id := fields[col][path]
		if id == "" {
			t.Fatal("missing inferred field", col, path)
		}
		return id
	}
	endpoint := func(col string) schemacatalog.RelationEndpoint {
		return schemacatalog.RelationEndpoint{Collection: col, Generation: generations[col]}
	}
	definitions := map[string]schemacatalog.RelationDefinition{
		"ownership": {Left: endpoint("items"), Right: endpoint("owners"), KeyMode: schemacatalog.ElementTupleV1, Pairs: []schemacatalog.RelationPair{
			{Left: field("items", `$["links"][]["principal"]`), Right: field("owners", `$["id"]`), Type: "string"},
			{Left: field("items", `$["links"][]["realm"]`), Right: field("owners", `$["realm"]`), Type: "string"},
		}},
		"membership": {Left: endpoint("owners"), Right: endpoint("groups"), Pairs: []schemacatalog.RelationPair{{Left: field("owners", `$["team"]`), Right: field("groups", `$["code"]`), Type: "string"}}},
	}
	var relations []collectionapi.RelationshipVersion
	for _, id := range []string{"ownership", "membership"} {
		var r schemacatalog.DeclaredRelation
		wire := call("PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: definitions[id]}, "")
		if json.Unmarshal(wire, &r) != nil {
			t.Fatal(string(wire))
		}
		wire = call("POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: r.Revision}, "")
		if json.Unmarshal(wire, &r) != nil || r.State != "approved" {
			t.Fatal(string(wire))
		}
		relations = append(relations, collectionapi.RelationshipVersion{ID: id, Revision: r.Revision})
	}
	phases := []string{"original"}
	if os.Getenv("PREPARED_CONTENT_IDENTITY_TEST") == "1" {
		phases = append(phases, "unrelated")
	}
	refreshVersions := func() {
		for i := range versions {
			for {
				wire := call("POST", "collections/"+versions[i].Collection+"/schema", map[string]any{}, "")
				var schema collectionapi.Schema
				if json.Unmarshal(wire, &schema) != nil {
					t.Fatal(string(wire))
				}
				if schema.Complete && schema.State == "ready" {
					versions[i].Generation = schema.Generation
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
	}
	var sumQuery collectionapi.Query
	var retained *collectionapi.QuerySnapshot
	clearWork := func() {
		if _, err := meter.work.take(ctx, os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")); err != nil {
			t.Fatal(err)
		}
	}
	if os.Getenv("PREPARED_MAINTENANCE_TEST") == "1" {
		phases = append(phases, "compacted")
	}
	for _, phase := range phases {
		if phase == "unrelated" {
			checkUnrelatedContentHTTP(t, ctx, c, control)
		}
		if phase == "compacted" {
			wire := call("POST", "collections/items/queries/snapshots/start", sumQuery, "")
			var result collectionapi.Result
			if json.Unmarshal(wire, &result) != nil || result.Snapshot == nil || result.Sum == nil || *result.Sum != "7" {
				t.Fatal("retain before rewrite", string(wire))
			}
			retained = result.Snapshot
			clearWork()
			compactPreparedJoin(t, ctx, c, control)
			// Direct requests bind explicit schema revisions. Refresh those
			// bindings after publication; the plan, field IDs and relationships
			// stay identical, with no model call or relationship reapproval.
			refreshVersions()
		}
		for _, tc := range []struct {
			name, mode, seed string
			reverse          bool
			count            int64
		}{
			{"forward_count", "count", "chosen", false, 1}, {"forward_sum", "sum", "chosen", false, 1},
			{"forward_raw", "records", "chosen", false, 1}, {"empty", "count", "absent", false, 0},
			{"reverse_array", "count", "chosen", true, 1},
		} {
			predicates := []queryspec.Predicate{{Side: "items", Field: field("items", `$["label"]`), Op: "eq", Value: json.RawMessage(`"` + tc.seed + `"`)},
				{Side: "items", Field: field("items", `$["links"][]["enabled"]`), Op: "eq", Value: json.RawMessage(`true`)},
				{Side: "groups", Field: field("groups", `$["active"]`), Op: "eq", Value: json.RawMessage(`true`)}}
			if tc.reverse {
				predicates = append([]queryspec.Predicate{{Side: "groups", Field: field("groups", `$["code"]`), Op: "eq", Value: json.RawMessage(`"g1"`)}}, predicates...)
			}
			p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "items", Output: "items", Mode: tc.mode, Relations: []string{"ownership", "membership"}, Predicates: predicates}
			if tc.mode == "sum" {
				p.SumField = field("items", `$["cost"]`)
			}
			q := collectionapi.Query{Collections: versions, Relationships: relations, Plan: p, Limits: queryspec.Limits{Rows: 10, Bytes: 4096}}
			if phase == "original" && tc.mode == "sum" {
				sumQuery = q
				sumQuery.Collections = append([]collectionapi.CollectionVersion(nil), q.Collections...)
			}
			before := meter.snapshot()
			started := time.Now()
			wire := call("POST", "collections/items/queries/execute", q, "")
			elapsed := time.Since(started)
			var result collectionapi.Result
			if json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != tc.count {
				t.Fatal(tc.name, string(wire))
			}
			if tc.mode == "sum" && (result.Sum == nil || *result.Sum != "7") {
				t.Fatal("sum", string(wire))
			}
			if tc.mode == "records" && (len(result.Records) != 1 || result.Records[0].ID != "one" || result.Records[0].Raw != chosen) {
				t.Fatal("raw", string(wire))
			}
			delta := meter.snapshot().minus(before)
			work, err := meter.work.take(ctx, os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
			if err != nil {
				t.Fatal("query work accounting", err)
			}
			if phase == "original" && tc.name == "forward_count" && work.DuckDB["posting_seed"].GET == 0 {
				t.Fatal("missing cold lookup accounting", work)
			}
			if executor == "duckdb" && work.DuckDB["execution"].Connections == 0 || executor == "trino" && len(work.Trino) == 0 {
				t.Fatal("missing execution accounting", work)
			}
			accounting, err := json.Marshal(work)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("posting_join_http phase=%s engine=%s case=%s count=%d seed=%d hops=%d elapsed_ms=%d work=%s", phase, executor, tc.name, result.Count, delta.admitted, delta.joinAdmitted, elapsed.Milliseconds(), accounting)
			if work.DuckDB["posting_seed"].Connections != 1 || work.DuckDB["posting_join"].Connections != 1 {
				t.Fatal("missing lookup accounting", work)
			}
			// Retain the actual read work when a bounded optimization falls back;
			// failing admission is still a failed gate, not missing evidence.
			if delta.admitted != 1 || delta.joinAdmitted != 2 {
				t.Fatal("query did not exercise both indexed join hops", tc.name, delta)
			}
		}
	}
	if retained != nil {
		var operation struct {
			ID string `json:"operation_id"`
		}
		wire := call("POST", "collections/owners/records/one/operations", nil, "")
		if json.Unmarshal(wire, &operation) != nil || operation.ID == "" {
			t.Fatal(string(wire))
		}
		call("DELETE", "collections/owners/records/one", nil, operation.ID)
		for {
			wire = call("GET", "collections/owners/records/one/operations/"+operation.ID, nil, "")
			var receipt collectionapi.Receipt
			if json.Unmarshal(wire, &receipt) != nil {
				t.Fatal(string(wire))
			}
			if receipt.Published {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		refreshVersions()
		current := sumQuery
		current.Collections = versions
		current.Plan.Mode = "count"
		current.Plan.SumField = ""
		wire = call("POST", "collections/items/queries/execute", current, "")
		var result collectionapi.Result
		if json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != 0 {
			t.Fatal("delete reused old join memberships", string(wire))
		}
		wire = call("POST", "collections/items/queries/snapshots/execute", map[string]any{"token": retained.Token, "query": sumQuery}, "")
		if json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != 1 || result.Sum == nil || *result.Sum != "7" {
			t.Fatal("retained cut changed after rewrite/delete", string(wire))
		}
		t.Log("coverage_mutation current_count=0 retained_count=1 retained_sum=7")
		call("POST", "collections/items/queries/snapshots/close", map[string]any{"token": retained.Token}, "")
	}
	if catchup {
		started := time.Now()
		drain, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for {
			var pending bool
			if err := control.QueryRowContext(drain, `SELECT EXISTS(SELECT 1 FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed)
 OR EXISTS(SELECT 1 FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE c.namespace=$1 AND c.tenant=$2 AND (w.requested>w.completed OR w.backfill_required))
 OR ($3 AND EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND tenant=$2 AND requested>completed))`, c.Warehouse, c.Tenant, !c.ExternalCountSummary).Scan(&pending); err != nil {
				t.Fatal("metadata final drain", err)
			}
			if !pending {
				break
			}
			select {
			case <-drain.Done():
				t.Fatal("metadata final drain", drain.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Logf("membership_catchup final_drain_ms=%d total_ms=%d count_worker_external=%t", time.Since(started).Milliseconds(), time.Since(startedIngest).Milliseconds(), c.ExternalCountSummary)
	}
}

// Cross the integer enrollment floor after a published generation. Both the
// old scope and the newly enrolled field must stay exact at their own cuts.
func testPreparedFieldExpansion(t *testing.T, ctx context.Context, db *sql.DB, c Config, call func(string, string, any, string) []byte) {
	t.Helper()
	const col = "field_expansion"
	const prefix = "collections/" + col
	collection := jsonprofile.Collection{TenantID: c.Tenant, CollectionID: col}
	value := jsonprofile.StableFieldID(collection, `$["value"]`)
	owner := jsonprofile.StableFieldID(collection, `$["owner"]`)
	tables, err := c.catalogTablesURL(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	load, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 10 * time.Second}, tables)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := c.queryOpener()(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	verifyOccurrences := func(n int, expanded bool) string {
		t.Helper()
		var table string
		var snapshot int64
		err := db.QueryRowContext(ctx, `SELECT w.derived_table_name,w.derived_snapshot::bigint
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, c.Warehouse, c.Tenant, col).Scan(&table, &snapshot)
		if err != nil {
			t.Fatal(err)
		}
		cut, err := load(ctx, table)
		if err != nil {
			t.Fatal(err)
		}
		var owners, values, distinctOwners, distinctValues int
		var firstOwnerOrigin string
		err = engine.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE field_id=$6),count(*) FILTER(WHERE field_id=$7),
 count(DISTINCT record_id) FILTER(WHERE field_id=$6),count(DISTINCT record_id) FILTER(WHERE field_id=$7),
 coalesce(min(source_snapshot) FILTER(WHERE field_id=$6 AND record_id='1'),'')
FROM iceberg_scan($1,snapshot_from_id:=$2) WHERE tenant=$3 AND namespace=$4 AND collection=$5`,
			cut.MetadataLocation, snapshot, c.Tenant, c.Warehouse, col, owner, value).
			Scan(&owners, &values, &distinctOwners, &distinctValues, &firstOwnerOrigin)
		wantValues := 0
		if expanded {
			wantValues = n
		}
		if err != nil || owners != n || distinctOwners != n || values != wantValues || distinctValues != wantValues || firstOwnerOrigin == "" {
			t.Fatalf("wrong physical index owner=%d/%d value=%d/%d first=%q: %v", owners, distinctOwners, values, distinctValues, firstOwnerOrigin, err)
		}
		return firstOwnerOrigin
	}
	write := func(first, last int) []collectionapi.After {
		t.Helper()
		var after []collectionapi.After
		for i := first; i <= last; i++ {
			id := fmt.Sprint(i)
			var operation struct {
				ID string `json:"operation_id"`
			}
			record := prefix + "/records/" + id
			if err := json.Unmarshal(call(http.MethodPost, record+"/operations", nil, ""), &operation); err != nil || operation.ID == "" {
				t.Fatal(operation, err)
			}
			call(http.MethodPut, record, fmt.Sprintf(`{"value":%d,"owner":"user-%d"}`, i, i), operation.ID)
			after = append(after, collectionapi.After{RecordID: id, OperationID: operation.ID})
		}
		return after
	}
	ready := func(n int, wantIndex bool, after []collectionapi.After) collectionapi.Query {
		t.Helper()
		for ctx.Err() == nil {
			var schema collectionapi.Schema
			if err := json.Unmarshal(call(http.MethodPost, prefix+"/schema", map[string]any{"after": after}, ""), &schema); err != nil {
				t.Fatal(err)
			}
			var complete, old, expanded bool
			err := db.QueryRowContext(ctx, `SELECT coalesce(bool_or(w.completed=w.requested AND NOT w.backfill_required AND w.indexed_records=$4),false),
 coalesce(bool_or((w.query_field_coverage->'fields'->>$5)::boolean),false),
 coalesce(bool_or((w.query_field_coverage->'fields'->>$6)::boolean),false)
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, c.Warehouse, c.Tenant, col, n, owner, value).Scan(&complete, &old, &expanded)
			if err != nil {
				t.Fatal(err)
			}
			if complete && schema.Complete && schema.State == "ready" {
				if !old || expanded != wantIndex {
					t.Fatal("wrong exact field coverage", n, old, expanded)
				}
				return collectionapi.Query{
					Collections: []collectionapi.CollectionVersion{{Collection: col, Generation: schema.Generation, After: after}},
					Limits:      queryspec.Limits{Rows: 100, Bytes: 1 << 20},
					Plan:        queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: col, Output: col, Mode: "sum", SumField: value},
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Fatal("field expansion did not finish", n, ctx.Err())
		return collectionapi.Query{}
	}
	sum := func(tail string, body any, n int64, total string) collectionapi.Result {
		t.Helper()
		var r collectionapi.Result
		err := json.Unmarshal(call(http.MethodPost, prefix+"/queries/"+tail, body, ""), &r)
		if err != nil || !r.Complete || r.Count != n || r.Sum == nil || *r.Sum != total {
			t.Fatal("exact result", tail, r, err)
		}
		return r
	}
	first := ready(6, false, write(1, 6))
	originalOwner := verifyOccurrences(6, false)
	pinned := sum("snapshots/start", first, 6, "21")
	if pinned.Snapshot == nil {
		t.Fatal("missing pinned source")
	}
	second := ready(8, true, write(7, 8))
	if origin := verifyOccurrences(8, true); origin != originalOwner {
		t.Fatal("new field caused an unchanged owner row to be re-extracted", originalOwner, origin)
	}
	current := sum("execute", second, 8, "36")
	replay := sum("snapshots/execute", map[string]any{"token": pinned.Snapshot.Token, "query": first}, 6, "21")
	if current.Source == replay.Source || replay.Source != pinned.Source {
		t.Fatal("unexpected source after enrollment", current.Source, replay.Source)
	}
	call(http.MethodPost, prefix+"/queries/snapshots/close", map[string]string{"token": pinned.Snapshot.Token}, "")
	t.Log("field expansion published exact old/new coverage and preserved the pinned answer")
}

// The only non-HTTP action is an operator maintenance request. No SQL edits to
// coverage, aliases, jobs or source identities; the ordinary child and completion
// transaction must publish the proof, and foreground queries must use it.
func compactPreparedJoin(t *testing.T, ctx context.Context, c Config, control *sql.DB) {
	t.Helper()
	db, admission, load, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	config := c.maintenanceConfig()
	config.Observe = func(_ lakerecords.MaintenanceJob, report []byte, err error) {
		t.Logf("coverage_rewrite success=%t report=%s", err == nil, strings.TrimSpace(string(report)))
	}
	command, err := lakerecords.NewMaintenanceCommand(config, load)
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	for _, name := range []string{"items", "owners", "groups"} {
		col := jsonprofile.Collection{TenantID: c.Tenant, CollectionID: name}
		job, err := admission.RequestMaintenance(ctx, col, 0, lakerecords.MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"})
		if err != nil {
			t.Fatal(name, err)
		}
		for turn := 0; turn < 16 && !job.Complete; turn++ {
			if _, err = admission.MaintenanceStep(ctx, command); err != nil {
				t.Fatal(name, err)
			}
			job, err = admission.Maintenance(ctx, col)
			if err != nil {
				t.Fatal(err)
			}
		}
		if !job.Complete || job.Result.Noop {
			t.Fatal("actual raw rewrite required", name, job)
		}
		var equivalent int64
		if err = control.QueryRowContext(ctx, `SELECT e.equivalent_snapshot FROM lake_admission.field_value_equivalence e
JOIN lake_admission.collections c USING(namespace,scope) JOIN lake_admission.field_value_work w USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection=$3 AND e.table_uuid=w.source_table_uuid AND e.source_snapshot=w.source_snapshot`, c.Warehouse, c.Tenant, name).Scan(&equivalent); err != nil || equivalent != job.Result.Snapshot {
			t.Fatal("verified alias missing", name, equivalent, job.Result.Snapshot, err)
		}
	}
	// Typed artifacts are physical-source-specific. Wait for the ordinary
	// worker; index source/count metadata must remain on the certified alias.
	for {
		var ready int
		err := control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.collections c
JOIN lake_admission.field_value_work w USING(namespace,scope)
JOIN lake_admission.field_value_equivalence e USING(namespace,scope)
JOIN lake_admission.projection_artifacts p USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection IN ('items','owners','groups')
AND e.table_uuid=w.source_table_uuid AND e.source_snapshot=w.source_snapshot
AND p.table_uuid=e.table_uuid AND p.snapshot_id=e.equivalent_snapshot`, c.Warehouse, c.Tenant).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("compaction catch-up", ready, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
