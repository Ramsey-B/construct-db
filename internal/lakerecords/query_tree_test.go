package lakerecords

import (
	"errors"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestJoinTreeRejectsInvalidGraph(t *testing.T) {
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"a": {}, "b": {}, "c": {}, "d": {}}}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{}, Relations: map[string]QueryRelation{}}
	for col := range cut.tables {
		cat.Collections[col] = QueryCollection{Fields: map[string]QueryField{"id": {Path: []string{"id"}, Type: "string"}}}
	}
	for _, edge := range []struct{ id, l, r string }{{"ab", "a", "b"}, {"bc", "b", "c"}, {"ca", "c", "a"}, {"cd", "c", "d"}, {"aa", "a", "a"}, {"ab2", "a", "b"}} {
		cat.Relations[edge.id] = QueryRelation{Left: edge.l, Right: edge.r, Pairs: []QueryPair{{Left: "id", Right: "id"}}}
	}
	base := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"ab", "bc", "cd"}}
	if _, err := compileLakeQuery(cut, cat, base, QueryLimits{100, 4096}); err != nil {
		t.Fatal(err)
	}
	for _, edges := range [][]string{{"ab", "bc", "ca"}, {"ab", "cd"}, {"aa"}, {"ab", "ab2"}, {"absent"}, {"ab", "ab"}} {
		p := base
		p.Relations = edges
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{100, 4096}); !errors.Is(err, ErrQueryPlan) {
			t.Fatal(edges, err)
		}
	}
	for _, pred := range []QueryPredicate{{Side: "z", Field: "id", Op: "eq", Value: []byte(`"x"`)}, {Side: "b", Field: "absent", Op: "eq", Value: []byte(`"x"`)}, {Side: "b", Field: "id", Op: "sql", Value: []byte(`"x"`)}} {
		p := base
		p.AnyOf = []queryspec.FilterBranch{{Predicates: []QueryPredicate{pred}}}
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{100, 4096}); !errors.Is(err, ErrQueryPlan) {
			t.Fatal(pred, err)
		}
	}
}

func TestJoinTreePipelinesSingleConsumerIntermediates(t *testing.T) {
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"a": {}, "b": {}, "c": {}, "d": {}}}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{}, Relations: map[string]QueryRelation{}}
	for _, name := range []string{"a", "b", "c", "d"} {
		cat.Collections[name] = QueryCollection{Fields: map[string]QueryField{"id": {Path: []string{"id"}, Type: "string"}}}
	}
	for _, edge := range []struct{ id, left, right string }{{"ab", "a", "b"}, {"bc", "b", "c"}, {"cd", "c", "d"}} {
		cat.Relations[edge.id] = QueryRelation{Left: edge.left, Right: edge.right, Pairs: []QueryPair{{Left: "id", Right: "id"}}}
	}
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"ab", "bc", "cd"}}
	q, err := compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"n0_base AS MATERIALIZED", "n1_base AS NOT MATERIALIZED", "n2_base AS NOT MATERIALIZED", "n3_base AS NOT MATERIALIZED", "b0_n0_keyed AS NOT MATERIALIZED", "b0_n1_keyed AS NOT MATERIALIZED", "matched AS NOT MATERIALIZED"} {
		if !strings.Contains(q.text, want) {
			t.Fatalf("missing bounded pipeline %q", want)
		}
	}
	if strings.Contains(q.text, "_keyed AS MATERIALIZED") {
		t.Fatal("single-consumer keyed branch forced a materialization barrier")
	}
	if strings.Contains(q.text, "_keyed AS NOT MATERIALIZED (SELECT DISTINCT") ||
		!strings.Contains(q.text, "unique_ids AS (SELECT DISTINCT id FROM matching_ids)") ||
		strings.Count(q.text, " SEMI JOIN b0_") != 3 || strings.Contains(q.text, "EXISTS (SELECT 1 FROM b0_") {
		t.Fatal("deduplication must occur at the parent boundary, with child semijoins intact")
	}

	plan.Mode = "records"
	q, err = compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(q.text, "matched AS MATERIALIZED") {
		t.Fatal("record result lost reusable matched evidence")
	}
}

func TestJoinTreeStreamsUnfilteredRawAggregateWithSourceChecks(t *testing.T) {
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"a": {rawIdentityVerified: true}}}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"a": {
		Fields: map[string]QueryField{"cost": {Path: []string{"cost"}, Type: "integer"}},
	}}}
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "sum", SumField: "cost"}
	q, err := compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(q.text, "unique_ids") || !strings.Contains(q.text, "inputs AS NOT MATERIALIZED") {
		t.Fatal("unfiltered aggregate rebuilt the source identities")
	}
	if len(q.checks) != 0 || strings.Contains(q.text, "count(DISTINCT record_id)") ||
		!strings.Contains(q.text, "lake_raw_valid(") {
		t.Fatal("receipt-backed aggregate repeated a uniqueness scan or lost byte validation")
	}
	cut.tables["a"] = TableSnapshot{}
	q, err = compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096})
	if err != nil || len(q.checks) == 0 || !strings.Contains(q.checks[0].text, "count(DISTINCT record_id)") {
		t.Fatal("raw aggregate without a publication receipt lost its source guard", err)
	}
	plan.Predicates = []QueryPredicate{{Side: "a", Field: "cost", Op: "eq", Value: []byte("1")}}
	q, err = compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(q.text, "unique_ids AS (SELECT DISTINCT id FROM matching_ids)") {
		t.Fatal("filtered aggregate bypassed its matching pipeline")
	}
	plan.Predicates = nil
	plan.Mode = "count"
	if _, err := compileLakeQuery(cut, cat, plan, QueryLimits{100, 4096}); !errors.Is(err, ErrQueryPlan) {
		t.Fatal("count accepted a sum field", err)
	}
}

func TestBulkOriginAggregateUsesOneRawScanWithoutAnArtifact(t *testing.T) {
	snapshot := TableSnapshot{
		rawIdentityVerified: true, rawBulkImport: true,
		projections: []scalarProjection{{Alias: "p_0001", Path: []string{"cost"}, Type: "integer"}},
	}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"a": snapshot}, projectedReady: map[string]bool{"n0": true}}
	catalog := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"a": {
		Fields: map[string]QueryField{"cost": {Path: []string{"cost"}, Type: "integer"}},
	}}}
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "sum", SumField: "cost"}
	const want = "pinned_raw_json"
	q, err := compileLakeQuery(cut, catalog, plan, QueryLimits{100, 4096})
	if err != nil || q.strategy != want || len(q.probes) != 0 || !strings.Contains(q.text, "lake_raw_valid(") || !q.serialRawAggregate {
		t.Fatalf("bulk aggregate lost its one-pass raw checks: strategy=%s probes=%d err=%v", q.strategy, len(q.probes), err)
	}
	snapshot.rawBulkImport = false
	cut.tables["a"] = snapshot
	q, err = compileLakeQuery(cut, catalog, plan, QueryLimits{100, 4096})
	if err != nil || q.strategy != "pinned_typed_scalar" || len(q.probes) != 1 {
		t.Fatalf("ordinary inline aggregate lost its projection: strategy=%s probes=%d err=%v", q.strategy, len(q.probes), err)
	}
}

func TestInlineCollectionSumValidatesAndStreamsExactValues(t *testing.T) {
	ctx := t.Context()
	db := stageTestDB(t)
	p := scalarProjection{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}
	var proof querySQL
	expression := proof.projectionProof(p, "")
	if _, err := db.ExecContext(ctx, `CREATE TEMP TABLE inline_sum AS SELECT *,
CASE WHEN NOT deleted THEN `+expression+` END p_0001_h FROM (
 SELECT 't' tenant_id,'c' collection_id,id record_id,1::BIGINT revision,'op' operation_id,
        repeat('a',64) content_hash,false projection_complete,deleted,v p_0001,s p_0001_s
 FROM (VALUES ('one',false,9223372036854775807::BIGINT,4),('two',false,2,4),('deleted',true,NULL,NULL)) r(id,deleted,v,s)
)`, proof.args...); err != nil {
		t.Fatal(err)
	}
	query := querySQL{}
	tenant, collection := query.param("t"), query.param("c")
	compiled := query.inlineCollectionSum("n0", "inline_sum", tenant, collection, TableSnapshot{}, p, true)
	execute := func() (QueryResult, error) {
		return executeLakeQuery(ctx, db, compiled, QueryCut{}, QueryPlan{Mode: "sum"}, QueryLimits{100, 4096})
	}
	result, err := execute()
	if err != nil || result.Count != 2 || result.Sum == nil || *result.Sum != "9223372036854775809" {
		t.Fatal("incorrect exact sum or tombstone handling", result, err)
	}
	update := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	update("UPDATE inline_sum SET p_0001=3 WHERE record_id='two'")
	if _, err = execute(); !errors.Is(err, ErrQueryCoverage) {
		t.Fatal("invalid value proof yielded an answer", err)
	}
	update("UPDATE inline_sum SET p_0001=NULL,p_0001_s=3 WHERE record_id='two'")
	update("UPDATE inline_sum SET p_0001_h="+expression+" WHERE record_id='two'", proof.args...)
	if _, err = execute(); !errors.Is(err, ErrQuerySchemaChanged) {
		t.Fatal("type drift did not request a replan", err)
	}
	update("UPDATE inline_sum SET p_0001_h=NULL,p_0001_s=NULL WHERE record_id='two'")
	if _, err = execute(); !errors.Is(err, ErrQueryCoverage) {
		t.Fatal("unprojected data did not signal raw fallback", err)
	}
}
