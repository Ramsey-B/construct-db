package lakerecords

import (
	"context"
	"database/sql"
	"jsonstorage/internal/schemacatalog"
	"testing"
	"time"
)

// Finite execution oracle, deliberately independent of sketch/candidate logic.
// Ten million actual key rows; group before joining so work is not a row product.
func TestHybridExactUnequalPopulations(t *testing.T) {
	if testing.Short() {
		t.Skip("ten-million-key execution gate")
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err = db.ExecContext(ctx, `SET memory_limit='256MB'; SET threads=2`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "SET temp_directory='"+t.TempDir()+"'"); err != nil {
		t.Fatal(err)
	}
	q := querySQL{validationText: relationshipEvidenceSQL([]string{
		"left_keyed AS (SELECT (i%1000)::BIGINT key_0 FROM range(2000) t(i))",
		"right_keyed AS (SELECT i::BIGINT key_0 FROM range(10000000) t(i))",
	}, []string{"SELECT 0 blocked"}, "0", 1)}
	start := time.Now()
	e, err := executeRelationshipEvidence(ctx, db, q)
	if err != nil {
		t.Fatal(err)
	}
	m, err := schemacatalog.MeasureExactRelationship(e, "left-fixture", "right-fixture")
	if err != nil || e.Left.DistinctKeys != 1000 || e.Right.DistinctKeys != 10000000 || e.MatchedDistinctKeys != 1000 || e.Left.MatchedRecords != 2000 || e.JoinPairs != "2000" || *m.LeftDistinctContainment != 1 || *m.RightDistinctContainment != 0.0001 || *m.LeftKeyedRecordCoverage != 1 {
		t.Fatal(e, m, err)
	}
	t.Logf("1000 distinct/2000 source rows vs 10000000 target keys: exact containment 1 and 0.0001, 2000 pairs; elapsed=%s, DuckDB memory limit=256MB threads=2", time.Since(start))
}
