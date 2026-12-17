package lakemaintenance

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

const recordIdentityProperty = "jsonstorage.maintenance.record-identity"
const recordIdentityVersion = "exact-rewrite-identities-v1"

// Compare all stored columns of the selected live inputs and outputs. Files
// are streamed to bounded job scratch; DuckDB owns the multiset comparison and
// spill. No record population or JSON payload is accumulated in Go.
func verifyRecordIdentityRewrite(ctx context.Context, tbl *table.Table, selected []table.FileScanTask, result table.CompactionGroupResult) (bool, error) {
	identityColumns := []string{"tenant_id", "collection_id", "record_id"}
	if _, ok := tbl.Schema().FindFieldByName("tenant_id"); !ok {
		identityColumns = []string{"tenant", "collection", "record_id"}
	}
	for _, name := range identityColumns {
		f, ok := tbl.Schema().FindFieldByName(name)
		if !ok || !f.Type.Equals(iceberg.PrimitiveTypes.String) {
			return false, nil
		}
	}
	if len(selected) != len(result.OldDataFiles) {
		return false, errors.New("identity rewrite selection differs")
	}
	old := map[string]bool{}
	for _, task := range selected {
		if old[task.File.FilePath()] {
			return false, errors.New("duplicate identity rewrite input")
		}
		old[task.File.FilePath()] = true
	}
	for _, f := range result.OldDataFiles {
		if !old[f.FilePath()] {
			return false, errors.New("identity rewrite escaped selection")
		}
		delete(old, f.FilePath())
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return false, err
	}
	dir, err := os.MkdirTemp("", "lake-rewrite-identity-")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(dir)
	db, err := openPostingSortDB(ctx, dir, 1, 1)
	if err != nil {
		return false, err
	}
	defer db.Close()
	var paths []string
	inputs := append([]iceberg.DataFile(nil), result.OldDataFiles...)
	// Preserve scan-task ordering, not the executor's removed-file ordering.
	for i := range selected {
		inputs[i] = selected[i].File
	}
	inputs = append(inputs, result.NewDataFiles...)
	physicalTypes := map[string]string{}
	for i, data := range inputs {
		path := filepath.Join(dir, fmt.Sprintf("part-%d.parquet", i))
		local := ""
		if staged, ok := fs.(interface{ localRewritePath(string) string }); ok {
			local = staged.localRewritePath(data.FilePath())
		}
		if local != "" {
			info, e := os.Stat(local)
			if e != nil {
				return false, e
			}
			if info.Size() != data.FileSizeBytes() {
				return false, errors.New("rewrite scratch size differs from manifest")
			}
			path = local
		} else {
			source, e := fs.Open(data.FilePath())
			if e != nil {
				return false, e
			}
			dest, e := os.Create(path)
			if e != nil {
				source.Close()
				return false, e
			}
			n, e := io.Copy(dest, source)
			e = errors.Join(e, dest.Close(), source.Close(), ctx.Err())
			if e != nil {
				return false, e
			}
			if n != data.FileSizeBytes() {
				return false, errors.New("rewrite file size differs from manifest")
			}
		}
		var e error
		var count int64
		if e = db.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet(?)", path).Scan(&count); e != nil {
			return false, e
		}
		if count != data.Count() {
			return false, errors.New("rewrite record count differs from manifest")
		}
		var invalid bool
		var invalidIdentity []string
		for _, name := range identityColumns {
			invalidIdentity = append(invalidIdentity, name+" IS NULL OR "+name+"=''")
		}
		if e = db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM read_parquet(?) WHERE "+strings.Join(invalidIdentity, " OR ")+")", path).Scan(&invalid); e != nil {
			return false, e
		}
		if invalid {
			return false, errors.New("invalid rewrite identity")
		}
		// The raw-record certificate needs every authoritative column, including
		// nullable tombstone payloads. A missing or coerced binary column is not proof.
		{
			rows, e := db.QueryContext(ctx, "DESCRIBE SELECT * FROM read_parquet(?)", path)
			if e != nil {
				return false, e
			}
			columns := map[string]string{}
			for rows.Next() {
				var name, kind string
				var nullable, key, def, extra sql.NullString
				if e = rows.Scan(&name, &kind, &nullable, &key, &def, &extra); e != nil {
					break
				}
				columns[name] = kind
				if previous, ok := physicalTypes[name]; ok && previous != kind {
					e = errors.New("rewrite column coercion cannot prove content equality")
					break
				}
				physicalTypes[name] = kind
			}
			e = errors.Join(e, rows.Err(), rows.Close())
			if e != nil {
				return false, e
			}
			if recordContentSchema(tbl.Schema()) {
				for name, kind := range rawRecordSQLTypes {
					if columns[name] != kind {
						return false, errors.New("rewrite raw column type differs")
					}
				}
			}
		}
		paths = append(paths, path)
	}
	if len(paths) == 0 {
		return false, errors.New("empty rewrite input")
	}
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = "'" + strings.ReplaceAll(p, "'", "''") + "'"
	}
	for _, name := range []string{"before_rows", "after_rows"} {
		if _, err = db.ExecContext(ctx, "CREATE TEMP TABLE "+name+" AS SELECT * FROM read_parquet(["+strings.Join(quoted, ",")+"],union_by_name=true) LIMIT 0"); err != nil {
			return false, err
		}
	}
	if _, err = db.ExecContext(ctx, "CREATE TEMP TABLE unit_deletes(pos BIGINT); CREATE TEMP TABLE staged_deletes(source VARCHAR,file_path VARCHAR,pos BIGINT)"); err != nil {
		return false, err
	}
	staged := map[string]int64{}
	for i, task := range selected {
		if len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return false, errors.New("unqualified identity rewrite deletes")
		}
		if _, err = db.ExecContext(ctx, "DELETE FROM unit_deletes"); err != nil {
			return false, err
		}
		deletes := make([]string, 0, len(task.DeleteFiles))
		for _, d := range task.DeleteFiles {
			deletes = append(deletes, d.FilePath())
			if count, ok := staged[d.FilePath()]; ok {
				if count != d.Count() {
					return false, errors.New("inconsistent shared identity delete")
				}
				continue
			}
			if err = stageIdentityDeletes(ctx, db, fs, d); err != nil {
				return false, err
			}
			staged[d.FilePath()] = d.Count()
		}
		if len(deletes) > 0 {
			wire, _ := json.Marshal(deletes)
			if _, err = db.ExecContext(ctx, "INSERT INTO unit_deletes SELECT pos FROM staged_deletes WHERE file_path=? AND source IN (SELECT unnest(CAST(? AS JSON)::VARCHAR[]))", task.File.FilePath(), string(wire)); err != nil {
				return false, err
			}
			var outside bool
			if err = db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM unit_deletes WHERE pos>=?)", task.File.Count()).Scan(&outside); err != nil {
				return false, err
			}
			if outside {
				return false, errors.New("identity delete outside source")
			}
		}
		if _, err = db.ExecContext(ctx, "INSERT INTO before_rows BY NAME SELECT * EXCLUDE(file_row_number) FROM read_parquet(?,file_row_number=true) u WHERE NOT EXISTS(SELECT 1 FROM unit_deletes d WHERE d.pos=u.file_row_number)", paths[i]); err != nil {
			return false, err
		}
	}
	for _, path := range paths[len(selected):] {
		if _, err = db.ExecContext(ctx, "INSERT INTO after_rows BY NAME SELECT * FROM read_parquet(?)", path); err != nil {
			return false, err
		}
	}
	var same bool
	err = db.QueryRowContext(ctx, "SELECT NOT EXISTS((SELECT * FROM before_rows EXCEPT ALL SELECT * FROM after_rows) UNION ALL (SELECT * FROM after_rows EXCEPT ALL SELECT * FROM before_rows))").Scan(&same)
	if err != nil {
		return false, err
	}
	if !same {
		return false, errors.New("rewrite changed exact record multiset")
	}
	return true, nil
}

const recordContentProperty = "jsonstorage.maintenance.record-content"
const recordContentVersion = "exact-rewrite-records-v1"

var rawRecordSQLTypes = map[string]string{"tenant_id": "VARCHAR", "collection_id": "VARCHAR", "record_id": "VARCHAR", "revision": "BIGINT", "operation_id": "VARCHAR", "deleted": "BOOLEAN", "raw_bytes": "BLOB", "content_hash": "VARCHAR", "profile_json": "BLOB", "projection_complete": "BOOLEAN"}

func recordContentSchema(schema *iceberg.Schema) bool {
	for name, kind := range rawRecordSQLTypes {
		field, ok := schema.FindFieldByName(name)
		if !ok {
			return false
		}
		var want iceberg.Type
		switch kind {
		case "VARCHAR":
			want = iceberg.PrimitiveTypes.String
		case "BIGINT":
			want = iceberg.PrimitiveTypes.Int64
		case "BOOLEAN":
			want = iceberg.PrimitiveTypes.Bool
		case "BLOB":
			want = iceberg.PrimitiveTypes.Binary
		}
		if !field.Type.Equals(want) {
			return false
		}
	}
	return true
}

// Position deletes are streamed into engine-owned storage. Unlike the bounded
// delete-consolidation helper this does not impose a 10,000-position ceiling or
// retain a Go map proportional to a selected file's delete population.
func stageIdentityDeletes(ctx context.Context, db *sql.DB, fs iceio.IO, data iceberg.DataFile) (resultErr error) {
	f, err := fs.Open(data.FilePath())
	if err != nil {
		return err
	}
	pr, err := file.NewParquetReader(f)
	if err != nil {
		f.Close()
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, pr.Close()) }()
	if pr.NumRows() != data.Count() {
		return errors.New("identity delete count differs from manifest")
	}
	ar, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	if err != nil {
		return err
	}
	rr, err := ar.GetRecordReader(ctx, nil, nil)
	if err != nil {
		return err
	}
	defer rr.Release()
	var seen int64
	for rr.Next() {
		r := rr.RecordBatch()
		if r.NumCols() != 2 || r.Schema().Field(0).Name != "file_path" || r.Schema().Field(1).Name != "pos" {
			return errors.New("unexpected identity delete columns")
		}
		paths, ok := r.Column(0).(*array.String)
		pos, ok2 := r.Column(1).(*array.Int64)
		if !ok || !ok2 || paths.NullN() != 0 || pos.NullN() != 0 {
			return errors.New("invalid identity delete columns")
		}
		type deletion struct {
			Path string `json:"path"`
			Pos  int64  `json:"pos"`
		}
		positions := make([]deletion, 0, r.NumRows())
		for i := 0; i < paths.Len(); i++ {
			if paths.Value(i) == "" || pos.Value(i) < 0 {
				return errors.New("invalid identity delete")
			}
			positions = append(positions, deletion{paths.Value(i), pos.Value(i)})
		}
		seen += r.NumRows()
		if len(positions) > 0 {
			wire, _ := json.Marshal(positions)
			if _, err = db.ExecContext(ctx, "INSERT INTO staged_deletes SELECT ?,x.path,x.pos FROM unnest(CAST(? AS JSON)::STRUCT(path VARCHAR,pos BIGINT)[]) t(x)", data.FilePath(), string(wire)); err != nil {
				return err
			}
		}
	}
	if err = rr.Err(); err != nil {
		return err
	}
	if seen != data.Count() {
		return errors.New("incomplete identity delete file")
	}
	return nil
}
