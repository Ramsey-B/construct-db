package authority

import (
	"context"
	"database/sql"
	"time"

	"github.com/jackc/pgx/v5"
)

type CleanupPreviewConfig struct {
	MinAge   time.Duration
	MaxFiles int
}

func DefaultCleanupPreviewConfig() CleanupPreviewConfig {
	return CleanupPreviewConfig{MinAge: 48 * time.Hour, MaxFiles: 256}
}
func (c CleanupPreviewConfig) valid() bool {
	return c.MinAge >= time.Hour && c.MinAge <= 365*24*time.Hour && c.MaxFiles >= 1 && c.MaxFiles <= 1024
}

// RetiredFile is catalog evidence, not an authorized deletion target. Paths are
// deliberately NOT resolved against a bucket or passed to a filesystem API.
type RetiredFile struct {
	ID          int64
	Path        string
	Relative    bool
	ScheduledAt time.Time
}
type CleanupPreview struct {
	Cutoff            time.Time
	Files             []RetiredFile
	Truncated         bool
	ReaderGateClosed  bool
	RegisteredReaders int64
	MaintenanceActive bool
	DeletionAllowed   bool // always false; this slice has no destructive executor
}

// PreviewCleanup is one read-only metadata snapshot. It does not run the native
// cleanup function, whose bind phase materializes all candidates even if an outer
// SQL LIMIT is used. This limits returned rows/path bytes, not PG scan cost.
// Registrations include overdue readers; age is never proof of termination.
func (s *Store) PreviewCleanup(ctx context.Context, cfg CleanupPreviewConfig) (out CleanupPreview, err error) {
	if !cfg.valid() {
		return out, ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var version, gateVersion int
	var binding, gateBinding, token, drain string
	err = tx.QueryRowContext(ctx, `SELECT c.version,c.binding,c.maintenance_token,g.version,g.binding,g.drain_token,
statement_timestamp()-$1*interval '1 microsecond', (SELECT count(*) FROM `+s.ns+`.reader_registrations)
FROM `+s.ns+`.control c CROSS JOIN `+s.ns+`.reader_gate g WHERE c.id=1 AND g.id=1`, cfg.MinAge.Microseconds()).Scan(&version, &binding, &token, &gateVersion, &gateBinding, &drain, &out.Cutoff, &out.RegisteredReaders)
	if err != nil {
		return out, err
	}
	if version != 3 || gateVersion != 1 || binding != s.Binding || gateBinding != binding {
		return out, ErrInvariant
	}
	out.ReaderGateClosed, out.MaintenanceActive = drain != "", token != ""
	schema := pgx.Identifier{s.Binding}.Sanitize()
	rows, err := tx.QueryContext(ctx, `SELECT data_file_id, CASE WHEN octet_length(path)<=4096 THEN path ELSE NULL END,path_is_relative,schedule_start
FROM `+schema+`.ducklake_files_scheduled_for_deletion WHERE schedule_start<$1 ORDER BY schedule_start,data_file_id,path LIMIT $2`, out.Cutoff, cfg.MaxFiles+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var file RetiredFile
		var path sql.NullString
		if err = rows.Scan(&file.ID, &path, &file.Relative, &file.ScheduledAt); err != nil {
			return CleanupPreview{}, err
		}
		if !path.Valid || path.String == "" {
			return CleanupPreview{}, ErrInvariant
		}
		file.Path = path.String
		if len(out.Files) == cfg.MaxFiles {
			out.Truncated = true
			break
		}
		out.Files = append(out.Files, file)
	}
	if err = rows.Err(); err != nil {
		return CleanupPreview{}, err
	}
	return out, nil
}
