package records

import (
	"context"
	"database/sql"
	"fmt"
	"math"
)

const catalogTotalsPageSize = 1024

// Record totals already live in the bounded cohort catalog. Only completeness
// totals need a new column. Initialization and the migration checkpoint are
// atomic, so reopening during migration does not reset committed progress.
func initCatalogTotals(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`ALTER TABLE schema_cohorts ADD COLUMN IF NOT EXISTS truncated_count BIGINT DEFAULT 0;
CREATE TABLE IF NOT EXISTS catalog_totals_migration(id INTEGER PRIMARY KEY,tenant_id VARCHAR,record_id VARCHAR,complete BOOLEAN);`); err != nil {
		return err
	}
	var exists int
	if err = tx.QueryRow("SELECT count(*) FROM catalog_totals_migration WHERE id=1").Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		if _, err = tx.Exec("UPDATE schema_cohorts SET truncated_count=0; INSERT INTO catalog_totals_migration VALUES(1,'','',false)"); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Runs before legacy profile reconstruction and before writers are admitted.
// Reconstructed profiles can then subtract their old completeness contribution
// normally. Only scalar IDs/flags are read: no raw payload or profile JSON.
// One transaction commits a page's deltas and cursor; restart cannot double count.
func (s *Store) backfillCatalogTotals(ctx context.Context) error {
	for {
		var tenant, id string
		var complete bool
		if err := s.db.QueryRowContext(ctx, "SELECT tenant_id,record_id,complete FROM catalog_totals_migration WHERE id=1").Scan(&tenant, &id, &complete); err != nil || complete {
			return err
		}
		rows, err := s.db.QueryContext(ctx, `SELECT tenant_id,record_id,cohort_id FROM record_profiles
WHERE truncated AND (tenant_id>? OR (tenant_id=? AND record_id>?)) ORDER BY tenant_id,record_id LIMIT ?`, tenant, tenant, id, catalogTotalsPageSize)
		if err != nil {
			return err
		}
		var page [][3]string
		for rows.Next() {
			var row [3]string
			if err = rows.Scan(&row[0], &row[1], &row[2]); err != nil {
				break
			}
			page = append(page, row)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return err
		}
		deltas := map[[2]string]int64{}
		for _, row := range page {
			deltas[[2]string{row[0], row[2]}]++
			tenant, id = row[0], row[1]
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		err = func() error {
			for key, count := range deltas {
				if err := addCohortTruncation(ctx, tx, key[0], key[1], count); err != nil {
					return err
				}
			}
			_, err := tx.ExecContext(ctx, "UPDATE catalog_totals_migration SET tenant_id=?,record_id=?,complete=? WHERE id=1", tenant, id, len(page) == 0)
			return err
		}()
		if err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
	}
}

func addCohortTruncation(ctx context.Context, tx *sql.Tx, tenant, cohort string, n int64) error {
	result, err := tx.ExecContext(ctx, `UPDATE schema_cohorts SET truncated_count=truncated_count+?
WHERE tenant_id=? AND cohort_id=? AND truncated_count>=0 AND truncated_count+?<=record_count`, n, tenant, cohort, n)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return fmt.Errorf("invalid cohort completeness contribution")
	}
	return nil
}

// At most maxCohorts regular rows plus the unclassified bucket per tenant.
// This does not consult optional description summaries or record profiles.
func (s *Store) catalogTotalsLocked(ctx context.Context, tenant string) (int64, int64, error) {
	// A small row read avoids building an aggregate query for at most 257
	// pairs. The extra row detects a broken catalog-cardinality invariant.
	rows, err := s.db.QueryContext(ctx, "SELECT record_count,truncated_count FROM schema_cohorts WHERE tenant_id=? LIMIT ?", tenant, maxCohorts+2)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	var count, truncated int64
	cells := 0
	for rows.Next() {
		var records, partial int64
		if err = rows.Scan(&records, &partial); err != nil {
			return 0, 0, err
		}
		cells++
		if cells > maxCohorts+1 || records < 0 || partial < 0 || partial > records || records > math.MaxInt64-count {
			return 0, 0, fmt.Errorf("invalid catalog totals")
		}
		count += records
		truncated += partial // partial <= records, so checked count bounds this too.
	}
	return count, truncated, rows.Err()
}
