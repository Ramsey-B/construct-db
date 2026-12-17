package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
)

func stageTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err = db.Exec(`SET memory_limit='256MB'; SET max_temp_directory_size='512MB'; SET threads=2; CREATE TABLE input AS SELECT * FROM ` + emptyQueryTable); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestQueryStageOrderSetting(t *testing.T) {
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	for _, prior := range []bool{true, false} {
		for _, failure := range []bool{false, true} {
			if _, err := db.Exec(fmt.Sprintf("SET preserve_insertion_order=%t", prior)); err != nil {
				t.Fatal(err)
			}
			statement := "CREATE TEMP TABLE setting_probe AS SELECT current_setting('preserve_insertion_order') observed"
			if failure {
				statement = "CREATE TEMP TABLE setting_probe AS SELECT * FROM nonexistent_source"
			}
			err := executeQueryStage(context.Background(), db, querySourceCheck{text: statement, stage: true})
			if (err != nil) != failure {
				t.Fatal("stage outcome", err)
			}
			var after bool
			if err = db.QueryRow("SELECT current_setting('preserve_insertion_order')").Scan(&after); err != nil || after != prior {
				t.Fatal("setting leaked", prior, after, err)
			}
			if !failure {
				var observed bool
				if err = db.QueryRow("SELECT observed FROM setting_probe").Scan(&observed); err != nil || observed {
					t.Fatal("stage retained insertion order", observed, err)
				}
				if _, err = db.Exec("DROP TABLE setting_probe"); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if _, err := db.Exec("SET preserve_insertion_order=true"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := executeQueryStage(ctx, db, querySourceCheck{text: "CREATE TEMP TABLE cancelled_stage AS SELECT sum(i) FROM range(1000000000000) t(i)", stage: true})
	if err == nil || ctx.Err() == nil {
		t.Fatal("cancelled stage accepted", err)
	}
	var restored bool
	if err = db.QueryRow("SELECT current_setting('preserve_insertion_order')").Scan(&restored); err != nil || !restored {
		t.Fatal("cancellation leaked setting", restored, err)
	}
	if _, err = db.Exec("DROP TABLE IF EXISTS cancelled_stage"); err != nil {
		t.Fatal(err)
	}
}

func resetStageInput(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.Exec(`DELETE FROM input; INSERT INTO input SELECT 't','c','id',1,'op',false,raw,sha256(raw),encode('{"version":"json-profile-v4","source":{"tenant_id":"t","collection_id":"c","slice":"id","snapshot":"1"},"coverage_complete":true}'),false FROM (SELECT encode('{"a":[{"x":"yes","padding":"` + strings.Repeat("z", 65536) + `"}]}') raw)`)
	if err != nil {
		t.Fatal(err)
	}
}

func stageTestQuery(t *testing.T, mode ...string) (querySQL, QueryCut, QueryPlan) {
	t.Helper()
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{"x": {Array: []string{"a"}, Path: []string{"x"}, Type: "string"}}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	p := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}}}
	if len(mode) > 0 {
		p.Mode = mode[0]
	}
	q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	q.text = strings.ReplaceAll(q.text, emptyQueryTable, "input")
	for i := range q.checks {
		q.checks[i].text = strings.ReplaceAll(q.checks[i].text, emptyQueryTable, "input")
	}
	for i := range q.recordCTEs {
		q.recordCTEs[i] = strings.ReplaceAll(q.recordCTEs[i], emptyQueryTable, "input")
	}
	return q, cut, p
}

func assertNoQueryStages(t *testing.T, db *sql.DB) {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM duckdb_tables() WHERE temporary AND starts_with(table_name,'lake_query_stage_')`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("staged tables survived execution: n=%d err=%v", n, err)
	}
}

func TestQueryStageOriginalChecks(t *testing.T) {
	db := stageTestDB(t)
	q, cut, p := stageTestQuery(t)
	for _, tc := range []struct {
		name, mutation string
		want           error
		count          int64
	}{
		{"valid", "", nil, 1},
		{"duplicate_id", `INSERT INTO input SELECT * FROM input`, ErrQueryCoverage, 0},
		{"wrong_tenant", `UPDATE input SET tenant_id='wrong'`, ErrQueryCoverage, 0},
		{"wrong_collection", `UPDATE input SET collection_id='wrong'`, ErrQueryCoverage, 0},
		{"null_identity", `UPDATE input SET record_id=NULL`, ErrQueryCoverage, 0},
		{"revision", `UPDATE input SET revision=0`, ErrQueryCoverage, 0},
		{"operation", `UPDATE input SET operation_id=''`, ErrQueryCoverage, 0},
		{"hash", `UPDATE input SET content_hash='bad'`, ErrQueryCoverage, 0},
		{"null_hash", `UPDATE input SET content_hash=NULL`, ErrQueryCoverage, 0},
		{"null_raw", `UPDATE input SET raw_bytes=NULL`, ErrQueryCoverage, 0},
		{"null_deleted", `UPDATE input SET deleted=NULL`, ErrQueryCoverage, 0},
		{"projection", `UPDATE input SET projection_complete=true`, ErrQueryCoverage, 0},
		{"bad_tombstone", `UPDATE input SET deleted=true`, ErrQueryCoverage, 0},
		{"tombstone", `UPDATE input SET deleted=true,raw_bytes=encode(''),content_hash=sha256(encode('')),profile_json=encode('')`, nil, 0},
		{"bad_profile", `UPDATE input SET profile_json=encode('{}')`, ErrQueryCoverage, 0},
		{"null_profile", `UPDATE input SET profile_json=NULL`, ErrQueryCoverage, 0},
		{"malformed", `UPDATE input SET raw_bytes=encode('{bad'),content_hash=sha256(encode('{bad'))`, ErrQueryCoverage, 0},
		{"off_filter_type", `UPDATE input SET raw_bytes=encode('{"a":[{"x":17}]}'),content_hash=sha256(encode('{"a":[{"x":17}]}'))`, ErrQuerySchemaChanged, 0},
		{"off_filter_ancestor", `UPDATE input SET raw_bytes=encode('{"a":true}'),content_hash=sha256(encode('{"a":true}'))`, ErrQuerySchemaChanged, 0},
		{"integrity_before_schema", `UPDATE input SET raw_bytes=encode('{"a":true}'),content_hash='bad'`, ErrQueryCoverage, 0},
		{"incomplete_duplicate", `UPDATE input SET raw_bytes=encode('{"a":[{"x":"no","x":"yes"}]}'),content_hash=sha256(encode('{"a":[{"x":"no","x":"yes"}]}')),profile_json=encode(replace(decode(profile_json),'"coverage_complete":true','"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys"]'))`, ErrQueryCoverage, 0},
		{"incomplete_unrelated_duplicate", `UPDATE input SET raw_bytes=encode('{"a":[{"x":"yes","other":1,"other":2}]}'),content_hash=sha256(encode('{"a":[{"x":"yes","other":1,"other":2}]}')),profile_json=encode(replace(decode(profile_json),'"coverage_complete":true','"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys"]'))`, nil, 1},
		{"unknown_incomplete_reason", `UPDATE input SET profile_json=encode(replace(decode(profile_json),'"coverage_complete":true','"coverage_complete":false,"incomplete_reasons":["unknown"]'))`, ErrQueryCoverage, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetStageInput(t, db)
			if tc.mutation != "" {
				if _, err := db.Exec(tc.mutation); err != nil {
					t.Fatal(err)
				}
			}
			out, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20})
			if !errors.Is(err, tc.want) || out.Count != tc.count || out.Complete != (tc.want == nil) {
				t.Fatalf("count=%d complete=%v error=%v want=%v", out.Count, out.Complete, err, tc.want)
			}
			assertNoQueryStages(t, db)
		})
	}
}

func TestQueryStageCompactAndIndependentMatching(t *testing.T) {
	db := stageTestDB(t)
	resetStageInput(t, db)
	q, cut, p := stageTestQuery(t)
	checked, err := q.checkSources(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := q.cleanupStages(db); err != nil {
			t.Error(err)
		}
	}()
	stage := q.stagedSources["left"]
	var doc string
	if err = db.QueryRow("SELECT doc FROM " + stage).Scan(&doc); err != nil || doc != `{"a":[{"x":"yes"}]}` {
		t.Fatal(doc, err)
	}
	var bytes, rawColumns int
	if err = db.QueryRow("SELECT sum(octet_length(encode(doc))) FROM " + stage).Scan(&bytes); err != nil || bytes > 64 {
		t.Fatal(bytes, err)
	}
	if err = db.QueryRow(`SELECT count(*) FROM duckdb_columns() WHERE database_name='temp' AND starts_with(table_name,'lake_query_stage_') AND column_name IN ('raw_bytes','profile_json')`).Scan(&rawColumns); err != nil || rawColumns != 0 {
		t.Fatal(rawColumns, err)
	}
	// Test-only removal after validation proves count matching consumes staged
	// fields, not a hidden second raw scan. Production never mutates pinned data.
	if _, err = db.Exec("DROP TABLE input"); err != nil {
		t.Fatal(err)
	}
	out, err := executeLakeQuery(context.Background(), db, checked, cut, p, QueryLimits{10, 1 << 20})
	if err != nil || out.Count != 1 || !out.Complete {
		t.Fatal(out, err)
	}
	assertNoQueryStages(t, db)
}

func TestRelationshipRawSourcesShareOneStage(t *testing.T) {
	field := QueryField{Path: []string{"id"}, Type: "string"}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"a": {}, "b": {}}}
	catalog := QueryCatalog{
		Tenant: "t",
		Collections: map[string]QueryCollection{
			"a": {Fields: map[string]QueryField{"id": field}},
			"b": {Fields: map[string]QueryField{"id": field}},
		},
		Relations: map[string]QueryRelation{
			"ab": {Left: "a", Right: "b", Pairs: []QueryPair{{Left: "id", Right: "id"}}},
		},
	}
	q, err := compileLakeQuery(cut, catalog, QueryPlan{Relation: "ab", Output: "left", Mode: "count"}, QueryLimits{Rows: 10, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if len(q.stagedTables) != 1 || len(q.stagedSources) != 2 {
		t.Fatalf("stages=%v sources=%v", q.stagedTables, q.stagedSources)
	}
	stages := 0
	for _, check := range q.checks {
		if !check.stage {
			continue
		}
		stages++
		if strings.Count(check.text, " UNION ALL ") != 1 || !strings.Contains(check.text, "'left' query_side") || !strings.Contains(check.text, "'right' query_side") {
			t.Fatalf("relationship stage did not coalesce both sources: %s", check.text)
		}
	}
	if stages != 1 {
		t.Fatalf("stage checks=%d, want 1", stages)
	}

	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"ab"}}
	q, err = compileLakeQuery(cut, catalog, plan, QueryLimits{Rows: 10, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	stages = 0
	for _, check := range q.checks {
		if check.stage {
			stages++
			if strings.Count(check.text, " UNION ALL ") != 1 || !strings.Contains(check.text, "'n0' query_side") || !strings.Contains(check.text, "'n1' query_side") {
				t.Fatalf("join-tree stage did not coalesce both sources: %s", check.text)
			}
		}
	}
	if stages != 1 || len(q.stagedTables) != 1 || len(q.stagedSources) != 2 {
		t.Fatalf("join-tree stage checks=%d tables=%v sources=%v", stages, q.stagedTables, q.stagedSources)
	}
}

func TestQueryStageCancellationAndFailureCleanup(t *testing.T) {
	db := stageTestDB(t)
	resetStageInput(t, db)
	for _, phase := range []string{"source_stage", "source_check", "matching", "page_integrity", "matching_page"} {
		t.Run(phase, func(t *testing.T) {
			q, cut, p := stageTestQuery(t)
			window := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 10, Bytes: 1 << 20}}
			if phase == "matching_page" || phase == "page_integrity" {
				q, cut, p = stageTestQuery(t, "records")
				if err := q.recordPageQuery(window); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
				if e.Phase == phase && (phase == "source_stage" && e.End || phase != "source_stage" && !e.End) {
					cancel()
				}
			})
			var err error
			if phase == "matching_page" || phase == "page_integrity" {
				_, err = executeRecordPage(ctx, db, q, cut, window)
			} else {
				_, err = executeLakeQuery(ctx, db, q, cut, p, QueryLimits{10, 1 << 20})
			}
			if err == nil {
				t.Fatal("canceled execution accepted")
			}
			assertNoQueryStages(t, db)
			if phase == "matching_page" || phase == "page_integrity" {
				out, err := executeRecordPage(context.Background(), db, q, cut, window)
				if err != nil || !out.PageComplete || out.Returned != 1 {
					t.Fatal("page reader reuse", out, err)
				}
				assertNoQueryStages(t, db)
				return
			}
			out, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20})
			if err != nil || !out.Complete || out.Count != 1 {
				t.Fatal("reader reuse", out, err)
			}
			assertNoQueryStages(t, db)
		})
	}
	q, cut, p := stageTestQuery(t)
	q.checks = append(q.checks, querySourceCheck{text: "SELECT missing_column"})
	if _, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20}); err == nil {
		t.Fatal("failed source accepted")
	}
	assertNoQueryStages(t, db)
	q, cut, p = stageTestQuery(t)
	q.checks = append(q.checks, querySourceCheck{text: "CREATE TEMP TABLE stage_failure AS SELECT * FROM nonexistent_source", stage: true})
	if _, err := executeLakeQuery(context.Background(), db, q, cut, p, QueryLimits{10, 1 << 20}); err == nil {
		t.Fatal("partial setup accepted")
	}
	assertNoQueryStages(t, db)
	q, cut, p = stageTestQuery(t)
	q.validationText = "SELECT missing_column"
	if _, err := executeRelationshipEvidence(context.Background(), db, q); err == nil {
		t.Fatal("failed validation accepted")
	}
	assertNoQueryStages(t, db)
}

func TestQueryStageCleanupFailureDiscardsResult(t *testing.T) {
	db := stageTestDB(t)
	resetStageInput(t, db)
	q, cut, p := stageTestQuery(t)
	ctx := WithQueryPhaseObserver(context.Background(), func(e QueryPhaseEvent) {
		// Matching has consumed/closed its rows, but cleanup has not run yet.
		if e.Phase == "matching" && e.End {
			_ = db.Close()
		}
	})
	out, err := executeLakeQuery(ctx, db, q, cut, p, QueryLimits{10, 1 << 20})
	if err == nil || out.Complete || out.Count != 0 {
		t.Fatal("cleanup failure returned data", out, err)
	}
}

func TestQueryStagerValidatesBeforePruning(t *testing.T) {
	fields, _ := json.Marshal([]QueryField{{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}})
	exec := (&queryStager{}).Executor().RowContextExecutor
	for _, raw := range []string{`{"a":[{"x":"yes"}],"unused":}`, string([]byte{'"', 0xff, '"'}), strings.Repeat("[", 10001) + "0" + strings.Repeat("]", 10001)} {
		got, err := exec(context.Background(), []driver.Value{[]byte(raw), fmt.Sprintf("%x", sha256.Sum256([]byte(raw))), false, string(fields)})
		if err != nil || got != nil {
			t.Fatal("invalid unselected bytes accepted", got, err)
		}
	}
}
