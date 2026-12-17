package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"jsonstorage/internal/schemacatalog"
	"testing"
	"time"
)

func TestExactRelationshipEvidenceSQL(t *testing.T) {
	db, e := sql.Open("duckdb", "")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctes := []string{"left_keyed AS (SELECT 'same' key_0 FROM range(100000))", "right_keyed AS (SELECT 'same' key_0 FROM range(80000))"}
	q := querySQL{validationText: relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1)}
	out, e := executeRelationshipEvidence(ctx, db, q)
	if e != nil || out.JoinPairs != "8000000000" || out.MaxKeyJoinPairs != "8000000000" || out.Left.MatchedRecords != 100000 || out.Right.MatchedRecords != 80000 || out.MaxMatchesPerLeft != 80000 || out.MaxMatchesPerRight != 100000 || out.MatchedDistinctKeys != 1 {
		t.Fatal(out, e)
	}
	// The physical inputs contain 180k keys, not the eight billion join pairs.
	for _, tt := range []struct {
		left, right string
		matched     int64
		pairs       string
	}{
		{"SELECT NULL::VARCHAR key_0", "SELECT NULL::VARCHAR key_0", 0, "0"},
		{"SELECT '' key_0", "SELECT '' key_0", 1, "1"},
		{"SELECT 'A' key_0", "SELECT 'a' key_0", 0, "0"},
		{"SELECT 9007199254740993::BIGINT key_0", "SELECT 9007199254740992::BIGINT key_0", 0, "0"},
		{"SELECT NULL::BIGINT key_0 WHERE FALSE", "SELECT 1::BIGINT key_0", 0, "0"},
	} {
		q.validationText = relationshipEvidenceSQL([]string{"left_keyed AS (" + tt.left + ")", "right_keyed AS (" + tt.right + ")"}, []string{"SELECT 0 blocked"}, "0", 1)
		out, e = executeRelationshipEvidence(ctx, db, q)
		if e != nil || out.MatchedDistinctKeys != tt.matched || out.JoinPairs != tt.pairs {
			t.Fatal(out, e, tt)
		}
	}
	q.validationText = relationshipEvidenceSQL(ctes, []string{"SELECT 1 blocked"}, "0", 1)
	if out, e = executeRelationshipEvidence(ctx, db, q); !errors.Is(e, ErrQueryCoverage) || out.Algorithm != "" {
		t.Fatal("coverage bypass", out, e)
	}
	q.transforms = true
	q.validationText = relationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "1", 1)
	if out, e = executeRelationshipEvidence(ctx, db, q); !errors.Is(e, ErrQueryPlan) || out.Algorithm != "" {
		t.Fatal("invalid operator bypass", out, e)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if out, e = executeRelationshipEvidence(canceled, db, q); e == nil || out.Algorithm != "" {
		t.Fatal("cancellation became evidence", out, e)
	}
	t.Log("180k keys produce exact eight-billion-pair count without row-pair expansion; null/empty/case/int64 boundaries, coverage, transform and cancellation guards pass")
}

func TestArrayRelationshipEvidenceSQL(t *testing.T) {
	db, e := sql.Open("duckdb", "")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Two parents share eight keys. Repeated elements are not new memberships;
	// a null-key parent and an empty-array parent still belong in parent totals.
	ctes := []string{
		"left_base AS (SELECT range id FROM range(4))",
		"right_base AS (SELECT range id FROM range(8))",
		"left_keyed AS (SELECT p.range id,k.range key_0 FROM range(2) p CROSS JOIN range(8) k CROSS JOIN range(3) dup UNION ALL SELECT 2,NULL)",
		"right_keyed AS (SELECT range id,range key_0 FROM range(8))",
	}
	q := querySQL{validationArray: true, validationText: arrayRelationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1)}
	out, e := executeRelationshipEvidence(ctx, db, q)
	if e != nil || out.Left.Records != 4 || out.Left.KeyedRecords != 2 || out.Left.KeyMemberships != 16 || out.Left.MatchedKeyMemberships != 16 || out.Left.MatchedRecords != 2 || out.Left.MaxMultiplicity != 2 || out.JoinPairs != "16" || !schemacatalog.AssessReference(out).LeftToRight {
		t.Fatal(out, e)
	}
	// Remove one target: every source parent still matches, but coverage is partial.
	ctes[3] = "right_keyed AS (SELECT range id,range key_0 FROM range(7))"
	q.validationText = arrayRelationshipEvidenceSQL(ctes, []string{"SELECT 0 blocked"}, "0", 1)
	out, e = executeRelationshipEvidence(ctx, db, q)
	if e != nil || out.Left.MatchedRecords != 2 || out.Left.MatchedKeyMemberships != 14 || schemacatalog.AssessReference(out).LeftToRight {
		t.Fatal(out, e)
	}
	m, e := schemacatalog.MeasureExactRelationship(out, "l", "r")
	if e != nil || out.MaxKeyJoinPairs != "2" || *m.LeftKeyedRecordCoverage != 1 || *m.LeftMembershipCoverage != 0.875 || *m.LargestKeyPairShare != 1.0/7 {
		t.Fatal("parent coverage hid missing memberships", out, m, e)
	}
}
