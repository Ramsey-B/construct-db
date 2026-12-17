package architecture

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

// Cold and hot are separate physical tables. The merge can only select hot
// inputs; retain the exact cold file identities as an independent proof.
func segmentMergeFiles(ctx context.Context, pg *sql.DB, binding, table string) (map[string]bool, int, int64, error) {
	if !segmentPrivateBinding.MatchString(binding) || (table != "segment_raw" && table != "segment_members") {
		return nil, 0, 0, authority.ErrInvalid
	}
	hotTable := "segment_hot_" + table[len("segment_"):]
	rows, err := pg.QueryContext(ctx, `SELECT f.data_file_id,f.path,f.file_size_bytes,t.table_name
 FROM `+scaleIdentifier(binding)+`.ducklake_data_file f JOIN `+scaleIdentifier(binding)+`.ducklake_table t ON t.table_id=f.table_id
 WHERE t.table_name IN ($1,$2) AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL
 LIMIT 2049`, table, hotTable)
	if err != nil {
		return nil, 0, 0, err
	}
	defer rows.Close()
	base := map[string]bool{}
	hotFiles, total := 0, 0
	var bytes int64
	for rows.Next() {
		var id, size int64
		var path, name string
		if err = rows.Scan(&id, &path, &size, &name); err != nil {
			return nil, 0, 0, err
		}
		total++
		if total > 2048 {
			return nil, 0, 0, authority.ErrInvalid
		}
		switch name {
		case table:
			base[fmt.Sprintf("%d/%s", id, path)] = true
		case hotTable:
			hotFiles++
			bytes += size
		default:
			return nil, 0, 0, authority.ErrInvariant
		}
	}
	if bytes > 32<<20 {
		return nil, 0, 0, authority.ErrInvalid
	}
	return base, hotFiles, bytes, rows.Err()
}

func (s segmentStore) mergeHot(t *testing.T, ctx context.Context, pg *sql.DB, binding string) error {
	defer s.enter()()
	for _, table := range []string{"segment_raw", "segment_members"} {
		before, files, bytes, err := segmentMergeFiles(ctx, pg, binding, table)
		if err != nil {
			return err
		}
		if files < 2 {
			continue
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		at := time.Now()
		hotTable := "segment_hot_" + table[len("segment_"):]
		var processed, created int64
		results, queryErr := tx.QueryContext(ctx, "CALL ducklake_merge_adjacent_files('lake',"+quote(hotTable)+",max_compacted_files=>1,max_file_size=>1000000)")
		err = queryErr
		if err != nil {
			tx.Rollback()
			return err
		}
		for results.Next() {
			var schema, name string
			var nIn, nOut int64
			if err = results.Scan(&schema, &name, &nIn, &nOut); err != nil {
				break
			}
			if schema != "main" || name != hotTable || nOut < 1 || nIn < 2*nOut {
				err = authority.ErrInvariant
				break
			}
			processed += nIn
			created += nOut
		}
		if err == nil {
			err = results.Err()
		}
		results.Close()
		if err != nil {
			tx.Rollback()
			return err
		}
		if processed == 0 && created == 0 {
			tx.Rollback()
			continue
		}
		if processed > int64(files) || created != 1 || processed < 2*created {
			tx.Rollback()
			return authority.ErrInvariant
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		after, _, _, err := segmentMergeFiles(ctx, pg, binding, table)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(before, after) {
			return fmt.Errorf("hot merge rewrote base files")
		}
		scaleLog(t, "SEGMENT_HOT_MERGE", map[string]any{"table": hotTable, "input_files": files, "input_bytes": bytes, "processed": processed, "created": created, "elapsed_ms": time.Since(at).Milliseconds(), "base_files_unchanged": true})
	}
	return nil
}
