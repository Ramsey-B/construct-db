package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const sourceUnitDeletePage = 128

func verifySourceUnitPopulation(ctx context.Context, db *sql.DB, file *schemaFile) error {
	var physical int64
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", file.Path).Scan(&physical); err != nil {
		return err
	}
	if physical != file.Records {
		return ErrEvidence
	}
	return nil
}

type nativeSourceUnit struct {
	sql             string
	args            []any
	deletePositions string
}

// One physical position contributes one row. Verify the file population, then
// subtract unique applicable deletes within this range. The typed writer still
// verifies the resulting staged population and all row evidence independently.
func (s nativeSourceUnit) projectionRows(ctx context.Context, db *sql.DB, file *schemaFile) (int64, error) {
	if err := verifySourceUnitPopulation(ctx, db, file); err != nil {
		return 0, err
	}
	physical := file.unitEnd() - file.RangeStart
	if s.deletePositions == "" {
		return physical, nil
	}
	var deleted int64
	err := db.QueryRowContext(ctx, "SELECT count(DISTINCT pos) FROM "+s.deletePositions+" WHERE pos>=? AND pos<?",
		file.RangeStart, file.unitEnd()).Scan(&deleted)
	if err != nil {
		return 0, err
	}
	if deleted < 0 || deleted > physical {
		return 0, ErrEvidence
	}
	return physical - deleted, nil
}

// A walk yields only applicable, snapshot-bound position-delete files. Its
// completion verifies the entire sealed link digest, including an empty tail.
// Consumers must not expose results until the walk returns successfully.
type sourceUnitDeleteWalk func(context.Context, func([]string) error) error

type schemaRangeDelete struct {
	Path      string
	Low, High int64
}

// The sealed delete-target metadata gives a conservative inclusive position
// span. Only a disjoint span can be excluded.
func sourceUnitDeleteLink(snapshot TableSnapshot, file schemaFile, row nativeInventoryRow) (string, bool, error) {
	if row.Kind != "link" || row.Parent != hashString(file.Path) {
		return "", false, ErrEvidence
	}
	var path string
	applies := true
	if file.RangeEnd != 0 {
		var span schemaRangeDelete
		if json.Unmarshal(row.Value, &span) != nil || span.Low < 0 || span.High < span.Low || span.High >= file.Records {
			return "", false, ErrEvidence
		}
		path = span.Path
		applies = span.Low < file.RangeEnd && span.High >= file.RangeStart
	} else if json.Unmarshal(row.Value, &path) != nil {
		return "", false, ErrEvidence
	}
	if !retentionPayloadPath(snapshot.MetadataLocation, path) {
		return "", false, ErrEvidence
	}
	return path, applies, nil
}

func sourceUnitWithDelete(version, path string) string {
	// Keep undivided files' existing immutable unit versions.
	encoded, _ := json.Marshal(path)
	return hashString(version + string(encoded))
}

func inventoryUnitDeletes(snapshot TableSnapshot, file schemaFile, read func(context.Context, string, int) ([]nativeInventoryRow, error)) sourceUnitDeleteWalk {
	return func(ctx context.Context, yield func([]string) error) error {
		if !file.validSchemaRange() || file.Unit.ID != file.unitID() || !retentionPayloadPath(snapshot.MetadataLocation, file.Path) || len(file.Deletes) != 0 {
			return ErrEvidence
		}
		version, after := nativeUnitSeed(snapshot, file), ""
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			links, err := read(ctx, after, sourceUnitDeletePage)
			if err != nil {
				return err
			}
			if len(links) > sourceUnitDeletePage {
				return ErrEvidence
			}
			paths := make([]string, 0, len(links))
			for _, link := range links {
				path, applies, err := sourceUnitDeleteLink(snapshot, file, link)
				if err != nil || link.Key <= after {
					return ErrEvidence
				}
				after = link.Key
				if applies {
					version = sourceUnitWithDelete(version, path)
					paths = append(paths, path)
				}
			}
			if len(paths) != 0 {
				if err = yield(paths); err != nil {
					return err
				}
			}
			if len(links) < sourceUnitDeletePage {
				if version != file.Unit.Version {
					return ErrEvidence
				}
				return nil
			}
		}
	}
}

func inlineUnitDeletes(paths []string) sourceUnitDeleteWalk {
	return func(ctx context.Context, yield func([]string) error) error {
		for start := 0; start < len(paths); start += sourceUnitDeletePage {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := yield(paths[start:min(start+sourceUnitDeletePage, len(paths))]); err != nil {
				return err
			}
		}
		return nil
	}
}

// withSourceUnit exposes one physical file with its applicable position deletes,
// never a filename filter over iceberg_scan. Only one bounded page of delete
// locations lives in Go; the engine owns the narrow position relation and its
// configured memory/spill limits. The same source can feed record paging or a
// typed artifact writer. The caller must hold the source's protected cut/use.
// Equality deletes/unsupported layouts are rejected by native inventory planning
// before this function; they must not be interpreted as position deletes here.
func withSourceUnit(ctx context.Context, db *sql.DB, file *schemaFile, walk sourceUnitDeleteWalk, consume func(nativeSourceUnit) error) (resultErr error) {
	if db == nil || file == nil || file.Path == "" || file.Records < 0 || !file.validSchemaRange() || walk == nil || consume == nil {
		return ErrEvidence
	}
	name := fmt.Sprintf("lake_unit_deletes_%d", queryStageSequence.Add(1))
	table := "temp.main." + name
	owner := querySQL{}
	defer func() { resultErr = errors.Join(resultErr, owner.cleanupStages(db)) }()
	err := walk(ctx, func(paths []string) error {
		if len(paths) == 0 || len(paths) > sourceUnitDeletePage {
			return ErrEvidence
		}
		if len(owner.stagedTables) == 0 {
			owner.stagedTables = []string{table}
			if _, err := db.ExecContext(ctx, "CREATE TEMP TABLE "+name+"(pos BIGINT NOT NULL)"); err != nil {
				return err
			}
		}
		args := []any{file.Records}
		for _, path := range paths {
			args = append(args, path)
		}
		args = append(args, file.Path)
		// Out-of-range positions for this file are damaged evidence. Unrelated
		// targets in an applicable delete file are deliberately not inspected.
		_, err := db.ExecContext(ctx, "INSERT INTO "+table+" SELECT DISTINCT CASE WHEN pos IS NULL OR pos<0 OR pos>=? THEN error('invalid source-unit delete position') ELSE pos END FROM read_parquet(["+strings.TrimSuffix(strings.Repeat("?,", len(paths)), ",")+"]) WHERE file_path=?", args...)
		return err
	})
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	source := nativeSourceUnit{sql: "read_parquet(?,file_row_number=true)", args: []any{file.Path}}
	if len(owner.stagedTables) != 0 {
		source.deletePositions = table
		source.sql = "(SELECT u.* FROM " + source.sql + " u WHERE NOT EXISTS (SELECT 1 FROM " + table + " d WHERE d.pos=u.file_row_number))"
	}
	if file.RangeEnd != 0 {
		source.sql = "(SELECT * FROM " + source.sql + " u WHERE u.file_row_number>=? AND u.file_row_number<?)"
		source.args = append(source.args, file.RangeStart, file.RangeEnd)
	}
	return consume(source)
}
