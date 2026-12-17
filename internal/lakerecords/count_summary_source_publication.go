package lakerecords

import (
	"context"
	"database/sql"
	"jsonstorage/internal/fieldvalue"
)

// A paged source set is owned by its generation's two tables. Reusing it on
// unrelated tables would let the original owner's retirement delete metadata
// behind a new reader. Replacement generations must seal their own source set.
func (a *Admission) checkCountSourceSetTables(ctx context.Context, tx *sql.Tx, values, fields string, p fieldvalue.CountSummaryProjection) error {
	if p.SourceSet.Version == fieldvalue.CountSummaryScopeSourceSetVersion {
		stored, err := a.trinoSummaryPublication(ctx, tx, p.SourceSet.ID)
		if err != nil {
			return err
		}
		if stored.ValuesTable != values || stored.FieldsTable != fields {
			return ErrConflict
		}
		return a.checkTrinoCountSourceSet(ctx, tx, p, false, "")
	}
	// Version two is read compatibility only. Its generation writer has been
	// retired; accepting a new binding would resurrect that ownership protocol.
	return ErrConflict
}
