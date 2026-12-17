package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
)

// Materialize the visible rows BEFORE sorting: Iceberg positions refer to the
// original file, never to the sorted output. Duplicate/shared delete entries
// are a set, and entries for other immutable paths cannot delete these rows.
// Inputs are bounded local copies made through the maintenance I/O budget.
func filterPostingPositionDeletes(ctx context.Context, temporary, input, original, output string, deletes []string, expected int64) (int64, error) {
	db, err := openPostingSortDB(ctx, temporary, 1, sortedPostingInitialSpillGiB)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var rows, removed, invalid int64
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", input).Scan(&rows); err != nil {
		return 0, err
	}
	if rows != expected {
		return 0, errors.New("posting input row count differs from Iceberg metadata")
	}
	deleteSource := "read_parquet([" + postingInputLiterals(deletes) + "])"
	if err = db.QueryRowContext(ctx, "SELECT count(DISTINCT pos),count(*) FILTER(WHERE pos IS NULL OR pos<0 OR pos>=?) FROM "+deleteSource+" WHERE file_path=?", rows, original).Scan(&removed, &invalid); err != nil {
		return 0, err
	}
	if invalid != 0 {
		return 0, errors.New("posting position delete is outside its input file")
	}
	statement := fmt.Sprintf(`COPY (
SELECT p.* EXCLUDE(file_row_number) FROM read_parquet(%s,file_row_number=true) p
WHERE NOT EXISTS (SELECT 1 FROM %s d WHERE d.file_path=%s AND d.pos=p.file_row_number)
) TO %s (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE %d)`, sqlLiteral(input), deleteSource, sqlLiteral(original), sqlLiteral(output), sortedPostingRowGroupV2)
	if err = db.QueryRowContext(ctx, statement).Scan(&rows); err != nil {
		return 0, err
	}
	if rows != expected-removed {
		return 0, errors.New("posting position-delete rewrite changed visible row count")
	}
	return rows, nil
}
