package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

func TestRelationshipMembershipProbe(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name, left, right, side string
		pairs, limit            int
		distinct, matched       int64
		status                  string
	}{
		{"partial", "SELECT unnest(['A','A','B',NULL]) key_0", "SELECT unnest(['B','B','C']) key_0", "left", 1, 8, 2, 1, "exact"},
		{"reverse", "SELECT unnest(['B','B','C']) key_0", "SELECT unnest(['A','A','B',NULL]) key_0", "right", 1, 8, 2, 1, "exact"},
		{"case", "SELECT 'A' key_0", "SELECT 'a' key_0", "left", 1, 8, 1, 0, "exact"},
		{"null", "SELECT NULL::VARCHAR key_0", "SELECT NULL::VARCHAR key_0", "left", 1, 8, 0, 0, "exact"},
		{"empty", "SELECT '' key_0", "SELECT '' key_0", "left", 1, 8, 1, 1, "exact"},
		{"int64", "SELECT 9007199254740993::BIGINT key_0", "SELECT 9007199254740992::BIGINT key_0", "left", 1, 8, 1, 0, "exact"},
		{"tuple_not_cross_product", "SELECT * FROM (VALUES ('A',1),('B',2)) t(key_0,key_1)", "SELECT * FROM (VALUES ('A',2),('B',1)) t(key_0,key_1)", "left", 2, 8, 2, 0, "exact"},
		{"tuple_match", "SELECT * FROM (VALUES ('A',1),('B',2)) t(key_0,key_1)", "SELECT * FROM (VALUES ('A',1),('B',1)) t(key_0,key_1)", "left", 2, 8, 2, 1, "exact"},
		{"overflow_is_unknown", "SELECT range key_0 FROM range(10)", "SELECT range key_0 FROM range(10)", "left", 1, 2, 3, 0, "domain_limit_exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := querySQL{validationText: "compiled", evidenceCTEs: []string{"left_keyed AS (" + tc.left + ")", "right_keyed AS (" + tc.right + ")"}, evidenceCoverage: []string{"SELECT 0 blocked"}, evidenceInvalid: "0"}
			in := schemacatalog.RelationshipProbe{Side: tc.side, MaxKeys: tc.limit, Definition: schemacatalog.RelationDefinition{Pairs: make([]schemacatalog.RelationPair, tc.pairs)}}
			got, e := executeRelationshipProbe(ctx, db, q, in)
			if e != nil || got.Status != tc.status || got.ObservedDistinct != tc.distinct {
				t.Fatal(got, e)
			}
			if tc.status == "exact" {
				if got.ReferenceDistinct == nil || *got.ReferenceDistinct != tc.distinct || got.MatchedDistinct == nil || *got.MatchedDistinct != tc.matched {
					t.Fatal(got)
				}
			} else if got.ReferenceDistinct != nil || got.MatchedDistinct != nil {
				t.Fatal("unknown counts must be null", got)
			}
			q.evidenceCoverage = []string{"SELECT 1 blocked"}
			if got, e = executeRelationshipProbe(ctx, db, q, in); !errors.Is(e, ErrQueryCoverage) || got.Method != "" {
				t.Fatal("coverage bypass", got, e)
			}
			q.evidenceCoverage, q.evidenceInvalid, q.transforms = []string{"SELECT 0 blocked"}, "1", true
			if got, e = executeRelationshipProbe(ctx, db, q, in); !errors.Is(e, ErrQueryPlan) || got.Method != "" {
				t.Fatal("transform bypass", got, e)
			}
		})
	}
}

func TestRelationshipMembershipUnequalPopulations(t *testing.T) {
	if testing.Short() {
		t.Skip("ten-million-key membership gate")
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
	q := querySQL{validationText: "compiled", evidenceCTEs: []string{
		"left_keyed AS (SELECT (i%1000)::BIGINT key_0 FROM range(2000) t(i))",
		"right_keyed AS (SELECT i::BIGINT key_0 FROM range(10000000) t(i))",
	}, evidenceCoverage: []string{"SELECT 0 blocked"}, evidenceInvalid: "0"}
	start := time.Now()
	got, err := executeRelationshipProbe(ctx, db, q, schemacatalog.RelationshipProbe{Side: "left", MaxKeys: 1024, Definition: schemacatalog.RelationDefinition{Pairs: []schemacatalog.RelationPair{{}}}})
	if err != nil || got.Status != "exact" || got.ReferenceDistinct == nil || *got.ReferenceDistinct != 1000 || got.MatchedDistinct == nil || *got.MatchedDistinct != 1000 {
		t.Fatal(got, err)
	}
	t.Logf("1000 reference keys / 10m target keys; exact matches=%d elapsed=%s memory_limit=256MB threads=2; target distinct count intentionally unmeasured", *got.MatchedDistinct, time.Since(start))
}
