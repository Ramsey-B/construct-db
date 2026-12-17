package trino

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec/querytest"
)

func TestQueryCoverageTrinoIceberg(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires capped local Trino/MinIO stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	bootstrapSummaryLake(t, ctx)
	c, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	run := func(sql string) Result {
		t.Helper()
		r, e := c.Query(ctx, sql)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	schema := fmt.Sprintf("query_coverage_%d", time.Now().UnixNano())
	run("CREATE SCHEMA lake." + schema)
	table := "lake." + schema + ".docs"
	run("CREATE TABLE " + table + " (id VARCHAR,raw VARCHAR) WITH (format='PARQUET',format_version=2)")
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed fixture", schema)
			return
		}
		cleanup, done := context.WithTimeout(context.Background(), 20*time.Second)
		defer done()
		for _, sql := range []string{"DROP TABLE " + table, "DROP SCHEMA lake." + schema} {
			if _, e := c.Query(cleanup, sql); e != nil {
				t.Error(e)
			}
		}
	})
	cases := querytest.CoverageCases()
	var tuples []string
	for _, tc := range cases {
		tuples = append(tuples, "("+literal(tc.Name)+","+literal(tc.Raw)+")")
	}
	for _, tc := range querytest.RecoveryReasonCases() {
		t.Run("reason-"+tc.Name, func(t *testing.T) {
			var q queryExpressions
			reasons := q.jsonDocument(q.param(tc.JSON))
			valid := q.recoverableProfile(reasons)
			sql, e := q.statement("SELECT (" + valid + ") IS NOT DISTINCT FROM TRUE FROM query_parameters p")
			if e != nil {
				t.Fatal(e)
			}
			r, e := c.Query(ctx, sql)
			if e != nil {
				t.Fatal(e)
			}
			if len(r.Rows) != 1 || string(r.Rows[0][0]) != fmt.Sprint(tc.Recoverable) {
				t.Fatal(r.Rows)
			}
		})
	}
	run("INSERT INTO " + table + " VALUES " + strings.Join(tuples, ","))
	snapshot, e := singleInt(run(`SELECT snapshot_id FROM lake."` + schema + `"."docs$history" ORDER BY made_current_at DESC LIMIT 1`))
	if e != nil {
		t.Fatal(e)
	}
	run("DELETE FROM " + table)
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			var q queryExpressions
			valid, e := q.fieldCoverage("b.j", tc.Field)
			if e != nil {
				t.Fatal(e)
			}
			id := q.param(tc.Name)
			sql, e := q.statement("SELECT " + valid + " FROM (SELECT id," + q.jsonDocument("raw") + " j FROM " + table + fmt.Sprintf(" FOR VERSION AS OF %d", snapshot) + ") b CROSS JOIN query_parameters p WHERE b.id=" + id)
			if e != nil {
				t.Fatal(e)
			}
			r, e := c.Query(ctx, sql)
			if e != nil {
				t.Fatal(e)
			}
			if len(r.Rows) != 1 || string(r.Rows[0][0]) != fmt.Sprint(tc.Covered) {
				t.Fatal(r.Rows)
			}
		})
	}
	if !t.Failed() {
		t.Logf("%d shared path-coverage cases passed against an immutable bucket-backed snapshot; %d profile-recovery reason cases passed", len(cases), len(querytest.RecoveryReasonCases()))
	}
}
