package lakerecords

import (
	"database/sql"
	"testing"

	"jsonstorage/internal/queryspec/querytest"
)

func TestSharedPathCoverageOracle(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range querytest.CoverageCases() {
		t.Run(tc.Name, func(t *testing.T) {
			var q querySQL
			v, err := q.fieldCoverage(q.param(tc.Raw)+"::JSON", tc.Field)
			if err != nil {
				t.Fatal(err)
			}
			var got bool
			if err = db.QueryRow("SELECT "+v, q.args...).Scan(&got); err != nil || got != tc.Covered {
				t.Fatal(got, err)
			}
		})
	}
}

func TestSharedProfileRecoveryReasons(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range querytest.RecoveryReasonCases() {
		t.Run(tc.Name, func(t *testing.T) {
			var got bool
			err := db.QueryRow("SELECT ("+rawCoverageRecoverable+") IS NOT DISTINCT FROM TRUE FROM (SELECT [NULL::JSON,NULL::JSON,NULL::JSON,?::JSON] profile)", tc.JSON).Scan(&got)
			if err != nil || got != tc.Recoverable {
				t.Fatal(got, err)
			}
		})
	}
}
