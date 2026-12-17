package records

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const maxReclamationSourceBytes int64 = 256 << 20
const reclamationHeadroom uint64 = 64 << 20

type CatalogCopy struct {
	Directory   string `json:"directory"`
	Path        string `json:"path"`
	SourceBytes int64  `json:"source_bytes"`
	CopyBytes   int64  `json:"copy_bytes"`
	Tables      int    `json:"tables"`
	Verified    bool   `json:"verified"`
}

// RebuildCatalogCopy is an offline, copy-only experiment, not live activation or
// bucket-only recovery. Stop the source owner cleanly first. The copy still shares
// archive pointers with the source and must not run concurrent maintenance.
// Nothing is overwritten/deleted. Failure can leave a private partial directory.
func RebuildCatalogCopy(ctx context.Context, source, parent string) (*CatalogCopy, error) {
	return rebuildCatalogCopy(ctx, source, parent, nil)
}

func rebuildCatalogCopy(ctx context.Context, source, parent string, afterCopy func(*sql.DB) error) (out *CatalogCopy, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	source, err = filepath.Abs(source)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(source)
	if err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("reclamation source must be an existing regular file, not a symlink")
	}
	if info.Size() <= 0 || info.Size() > maxReclamationSourceBytes {
		return nil, problem("budget_exceeded", "offline reclamation source must fit 256 MiB")
	}
	if wal, e := os.Stat(source + ".wal"); e == nil && wal.Size() > 0 {
		return nil, fmt.Errorf("source has a WAL; stop and close its owner cleanly before reclamation")
	} else if e != nil && !os.IsNotExist(e) {
		return nil, e
	}
	parent, err = filepath.Abs(parent)
	if err != nil {
		return nil, err
	}
	if p, e := os.Stat(parent); e != nil || !p.IsDir() {
		return nil, fmt.Errorf("reclamation output parent must be an existing directory")
	}
	space, err := filesystemSpace(parent)
	if err != nil {
		return nil, err
	}
	// Admission heuristic, not an allocation reservation or decompressed bound.
	if space.Available < uint64(info.Size())*2+reclamationHeadroom {
		return nil, problem("disk_pressure", "insufficient output workspace for offline reclamation")
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if _, err = db.ExecContext(ctx, "ATTACH "+literal(source)+" AS reclaim_source (READ_ONLY)"); err != nil {
		return nil, err
	}
	// This verifier intentionally supports the service's persistent main-schema
	// tables/indexes only. Reject other object kinds instead of silently omitting
	// their semantics from validation. Temporary secrets/tables are not copied.
	var unsupported int64
	err = db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM duckdb_schemas() WHERE database_name='reclaim_source' AND schema_name!='main')+
 (SELECT count(*) FROM duckdb_views() WHERE database_name='reclaim_source' AND NOT internal)+
 (SELECT count(*) FROM duckdb_sequences() WHERE database_name='reclaim_source')+
 (SELECT count(*) FROM duckdb_types() WHERE database_name='reclaim_source' AND NOT internal)+
 (SELECT count(*) FROM duckdb_functions() WHERE database_name='reclaim_source' AND function_type IN ('macro','table_macro'))`).Scan(&unsupported)
	if err != nil {
		return nil, err
	}
	if unsupported != 0 {
		return nil, fmt.Errorf("offline copy verifier supports main-schema tables and indexes only")
	}
	var tables int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_tables() WHERE database_name='reclaim_source' AND NOT temporary").Scan(&tables); err != nil {
		return nil, err
	}
	if tables > 128 {
		return nil, problem("budget_exceeded", "offline reclamation exceeds 128 tables")
	}
	dir, err := os.MkdirTemp(parent, "catalog-copy-")
	if err != nil {
		return nil, err
	}
	out = &CatalogCopy{Directory: dir, Path: filepath.Join(dir, "candidate.partial.duckdb"), SourceBytes: info.Size()}
	if _, err = db.ExecContext(ctx, "ATTACH "+literal(out.Path)+" AS reclaim_target"); err != nil {
		return out, err
	}
	if _, err = db.ExecContext(ctx, "COPY FROM DATABASE reclaim_source TO reclaim_target"); err != nil {
		return out, err
	}
	if afterCopy != nil {
		if err = afterCopy(db); err != nil {
			return out, err
		}
	}
	if out.Tables, err = verifyCatalogCopy(ctx, db); err != nil {
		return out, err
	}
	if _, err = db.ExecContext(ctx, "CHECKPOINT reclaim_target; DETACH reclaim_target; DETACH reclaim_source"); err != nil {
		return out, err
	}
	if err = db.Close(); err != nil {
		return out, err
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if err = syncCatalogFile(out.Path); err != nil {
		return out, err
	}
	final := filepath.Join(dir, "catalog.duckdb") // Unique private directory; never a caller's existing file.
	if err = os.Rename(out.Path, final); err != nil {
		return out, err
	}
	out.Path = final
	if err = syncCatalogFile(dir); err != nil {
		return out, err
	}
	if err = syncCatalogFile(parent); err != nil {
		return out, err
	}
	copyInfo, err := os.Stat(final)
	if err != nil {
		return out, err
	}
	out.CopyBytes = copyInfo.Size()
	out.Verified = true
	return out, nil
}

func syncCatalogFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func identifier(s string) string { // Identifiers originate only in introspected catalog metadata.
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func verifyCatalogCopy(ctx context.Context, db *sql.DB) (int, error) {
	// Catalog identity/OIDs and physical allocation are deliberately excluded.
	metadata := []string{
		`SELECT schema_name,table_name,sql FROM duckdb_tables() WHERE database_name=%s AND NOT temporary`,
		`SELECT table_schema,table_name,column_name,ordinal_position,column_default,is_nullable,data_type FROM information_schema.columns WHERE table_catalog=%s`,
		`SELECT schema_name,table_name,constraint_type,constraint_text,constraint_column_names FROM duckdb_constraints() WHERE database_name=%s`,
		`SELECT schema_name,table_name,index_name,is_unique,expressions FROM duckdb_indexes() WHERE database_name=%s`,
	}
	for _, q := range metadata {
		if err := compareCopyRows(ctx, db, fmt.Sprintf(q, "'reclaim_source'"), fmt.Sprintf(q, "'reclaim_target'")); err != nil {
			return 0, err
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT table_name FROM duckdb_tables() WHERE database_name='reclaim_source' AND schema_name='main' AND NOT temporary ORDER BY table_name LIMIT 129")
	if err != nil {
		return 0, err
	}
	var names []string
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			rows.Close()
			return 0, err
		}
		names = append(names, name)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(names) > 128 {
		return 0, problem("budget_exceeded", "offline reclamation exceeds 128 tables")
	}
	for _, name := range names {
		if err = compareCopyRows(ctx, db, "SELECT * FROM reclaim_source.main."+identifier(name), "SELECT * FROM reclaim_target.main."+identifier(name)); err != nil {
			return 0, err
		}
	}
	return len(names), nil
}

func compareCopyRows(ctx context.Context, db *sql.DB, a, b string) error {
	var differences int64
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM (("+a+" EXCEPT ALL "+b+") UNION ALL ("+b+" EXCEPT ALL "+a+")) differences").Scan(&differences); err != nil {
		return err
	}
	if differences != 0 {
		return problem("archive_mismatch", "reclaimed catalog differs from source schema or rows")
	}
	return nil
}
