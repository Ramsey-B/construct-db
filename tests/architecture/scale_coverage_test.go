package architecture

import (
	"context"
	"database/sql"
	"testing"
)

// Mutate only private transaction state. Both routes must agree on the decision
// and, when executable, on an independent expected count in that same snapshot.
func selectiveCoverageRegression(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex, n int) {
	t.Helper()
	for _, tc := range []struct {
		name, sql, route string
		invalid          bool
	}{
		{"valid", "SELECT 1", "element_index", false},
		{"missing_coverage", "DELETE FROM lake.index_coverage WHERE tenant='a'", "fallback_coverage", false},
		{"stale", "UPDATE lake.index_coverage SET revision=revision-1 WHERE tenant='a'", "fallback_coverage", false},
		{"wrong_definition", "UPDATE lake.index_coverage SET fingerprint='wrong' WHERE tenant='a'", "fallback_coverage", false},
		{"incomplete", "UPDATE lake.index_coverage SET complete=false WHERE tenant='a'", "fallback_coverage", false},
		{"null_complete", "UPDATE lake.index_coverage SET complete=NULL WHERE tenant='a'", "fallback_coverage", false},
		{"duplicate_coverage", "INSERT INTO lake.index_coverage SELECT * FROM lake.index_coverage WHERE tenant='a'", "fallback_coverage", false},
		{"missing_epoch", "DELETE FROM lake.source_epochs WHERE tenant='a'", "", true},
		{"duplicate_epoch", "INSERT INTO lake.source_epochs SELECT * FROM lake.source_epochs WHERE tenant='a'", "", true},
	} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, tc.sql); err != nil {
			tx.Rollback()
			t.Fatal(tc.name, err)
		}
		var oldRevision int64
		for _, combined := range []bool{false, true} {
			r, err := x.routeSnapshot(ctx, tx, c, selectivePlan(0), "a", combined)
			if tc.invalid {
				if err == nil {
					tx.Rollback()
					t.Fatal(tc.name, "ambiguous authority accepted", combined)
				}
				continue
			}
			if err != nil || r.Name != tc.route {
				tx.Rollback()
				t.Fatal(tc.name, r.Name, err, combined)
			}
			if !combined {
				oldRevision = r.Revision
			} else if r.Revision != oldRevision {
				tx.Rollback()
				t.Fatal(tc.name, "revision mismatch")
			}
			var got int64
			if err := tx.QueryRowContext(ctx, r.SQL, r.Args...).Scan(&got); err != nil || got != selectiveOracle(n, 0, nil) {
				tx.Rollback()
				t.Fatal(tc.name, "answer mismatch", got, err)
			}
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	scaleLog(t, "SELECTIVE_COVERAGE_EQUIVALENCE", map[string]any{"cases": 9, "routes": 2, "duplicate_epoch_rejected": true, "null_complete_fallback": true})
}
