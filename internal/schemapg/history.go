package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const historyDDL = `
CREATE TABLE IF NOT EXISTS json_schema.history (
 id BIGSERIAL PRIMARY KEY,
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), header BYTEA NOT NULL,
 until_at TIMESTAMPTZ NOT NULL,
 UNIQUE(namespace,tenant,collection,revision), CHECK(octet_length(header)<=65536)
);
CREATE INDEX IF NOT EXISTS schema_history_expiry ON json_schema.history(namespace,until_at);
CREATE TABLE IF NOT EXISTS json_schema.history_fields (
 generation_id BIGINT NOT NULL REFERENCES json_schema.history(id) ON DELETE CASCADE,
 field_id TEXT NOT NULL, path TEXT COLLATE "C" NOT NULL,
 path_prefix BYTEA NOT NULL, search TEXT NOT NULL, types JSONB NOT NULL, field JSONB NOT NULL,
 PRIMARY KEY(generation_id,field_id)
);
CREATE INDEX IF NOT EXISTS schema_history_path ON json_schema.history_fields(generation_id,path_prefix);
CREATE INDEX IF NOT EXISTS schema_history_search ON json_schema.history_fields USING gin(search gin_trgm_ops);
CREATE INDEX IF NOT EXISTS schema_history_types ON json_schema.history_fields USING gin(types);
`

func (r *Repository) RetainGeneration(ctx context.Context, c jsonprofile.Collection, revision int64, until time.Time) (schemacatalog.Generation, time.Time, error) {
	var g schemacatalog.Generation
	if c.Validate() != nil || revision < 1 {
		return g, time.Time{}, schemacatalog.ErrSearch
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return g, time.Time{}, err
	}
	defer tx.Rollback()
	var now time.Time
	if err = tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return g, time.Time{}, err
	}
	if until.IsZero() {
		until = now.Add(5 * time.Minute)
	}
	if !until.After(now) {
		// No record values, tenant identifiers or session tokens in diagnostics.
		// Distinguish actual expiry from a backwards store-clock observation.
		slog.WarnContext(ctx, "schema retention deadline rejected", "reason", "deadline_elapsed",
			"store_now", now.UTC().Format(time.RFC3339Nano),
			"deadline", until.UTC().Format(time.RFC3339Nano), "remaining", until.Sub(now))
		return g, time.Time{}, schemacatalog.ErrHistoryExpired
	}
	if maximum := now.Add(5 * time.Minute); until.After(maximum) {
		// A previous collection may have observed a later store clock. Keep the
		// bound by shortening the requested deadline, never extending it or
		// rejecting a fresh session merely because wall time stepped backwards.
		slog.WarnContext(ctx, "schema retention deadline shortened", "reason", "deadline_beyond_window",
			"store_now", now.UTC().Format(time.RFC3339Nano),
			"requested_deadline", until.UTC().Format(time.RFC3339Nano),
			"effective_deadline", maximum.UTC().Format(time.RFC3339Nano))
		until = maximum
	}
	var currentID int64
	var header []byte
	// Publication updates this row before replacing its indexed fields. The share
	// lock makes the first SQL-side archive copy atomic with that publication; no
	// bucket access, model inference or per-field application round trips occur.
	err = tx.QueryRowContext(ctx, `SELECT revision,catalog_id,header FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3 FOR SHARE`, r.namespace, c.TenantID, c.CollectionID).Scan(&g.Revision, &currentID, &header)
	if errors.Is(err, sql.ErrNoRows) {
		return g, time.Time{}, schemacatalog.ErrNotFound
	}
	if err != nil {
		return g, time.Time{}, err
	}
	if g.Revision != revision {
		return g, time.Time{}, schemacatalog.ErrConflict
	}
	if len(header) == 0 || len(header) > 64<<10 || json.Unmarshal(header, &g.Profile) != nil || g.Profile.Source.Collection != c || len(g.Profile.Fields) != 0 || g.Require(g.Profile.Source) != nil {
		return g, time.Time{}, schemacatalog.ErrNotReady
	}
	var id int64
	err = tx.QueryRowContext(ctx, `INSERT INTO json_schema.history(namespace,tenant,collection,revision,header,until_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING id`, r.namespace, c.TenantID, c.CollectionID, revision, header, until).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		// Concurrent retained queries share the immutable rows; only extend their
		// lifetime when a NEW session starts. Cleanup's row lock serializes renewal.
		err = tx.QueryRowContext(ctx, `UPDATE json_schema.history SET until_at=GREATEST(until_at,$6) WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4 AND header=$5 RETURNING id`, r.namespace, c.TenantID, c.CollectionID, revision, header, until).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return g, time.Time{}, schemacatalog.ErrConflict
		}
	} else if err == nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.history_fields(generation_id,field_id,path,path_prefix,search,types,field) SELECT $1,field_id,path,path_prefix,search,types,field-'examples'-'value_domain' FROM json_schema.fields WHERE catalog_id=$2`, id, currentID)
	}
	if err != nil {
		return g, time.Time{}, err
	}
	if err = tx.Commit(); err != nil {
		return g, time.Time{}, err
	}
	return g, until, nil
}

func (r *Repository) historyHeader(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection, revision int64) (schemacatalog.Generation, int64, error) {
	var g schemacatalog.Generation
	if c.Validate() != nil || revision < 1 {
		return g, 0, schemacatalog.ErrSearch
	}
	var id int64
	var b []byte
	err := tx.QueryRowContext(ctx, `SELECT id,header FROM json_schema.history WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4 AND until_at>clock_timestamp()`, r.namespace, c.TenantID, c.CollectionID, revision).Scan(&id, &b)
	if errors.Is(err, sql.ErrNoRows) {
		return g, 0, schemacatalog.ErrHistoryExpired
	}
	if err != nil {
		return g, 0, err
	}
	g.Revision = revision
	if len(b) == 0 || len(b) > 64<<10 || json.Unmarshal(b, &g.Profile) != nil || g.Profile.Source.Collection != c || len(g.Profile.Fields) != 0 || g.Require(g.Profile.Source) != nil {
		return g, 0, schemacatalog.ErrNotReady
	}
	return g, id, nil
}

func (r *Repository) SearchGeneration(ctx context.Context, c jsonprofile.Collection, s schemacatalog.Search) (schemacatalog.Page, error) {
	var out schemacatalog.Page
	if err := s.Validate(); err != nil {
		return out, err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	g, id, err := r.historyHeader(ctx, tx, c, s.Revision)
	if err != nil {
		return out, err
	}
	args := []any{id, pathPrefix(s.AfterPath), s.AfterPath, s.Limit + 1}
	query := `SELECT field FROM json_schema.history_fields WHERE generation_id=$1 AND path_prefix >= $2 AND path > $3 COLLATE "C"`
	if s.Text != "" {
		args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(s.Text))+"%")
		query += ` AND search LIKE $5 ESCAPE '\'`
	}
	if s.Type != "" {
		args = append(args, s.Type)
		query += fmt.Sprintf(" AND types ? $%d", len(args))
	}
	query += ` ORDER BY path_prefix,path LIMIT $4`
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.Header = g
	out.Fields = []jsonprofile.Field{}
	for rows.Next() {
		var b []byte
		var f jsonprofile.Field
		if err = rows.Scan(&b); err != nil {
			return schemacatalog.Page{}, err
		}
		if json.Unmarshal(b, &f) != nil {
			return schemacatalog.Page{}, schemacatalog.ErrNotReady
		}
		if len(out.Fields) == s.Limit {
			out.NextPath = out.Fields[len(out.Fields)-1].Path
			break
		}
		f.Examples = nil
		out.Fields = append(out.Fields, f)
	}
	if err = rows.Err(); err != nil {
		return schemacatalog.Page{}, err
	}
	if err = rows.Close(); err != nil {
		return schemacatalog.Page{}, err
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.Page{}, err
	}
	return out, nil
}

func (r *Repository) LookupGeneration(ctx context.Context, c jsonprofile.Collection, revision int64, ids []string) (schemacatalog.Generation, error) {
	var g schemacatalog.Generation
	if err := schemacatalog.ValidateLookup(revision, ids); err != nil {
		return g, err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return g, err
	}
	defer tx.Rollback()
	g, id, err := r.historyHeader(ctx, tx, c, revision)
	if err != nil {
		return g, err
	}
	wanted := map[string]bool{}
	for _, v := range ids {
		wanted[v] = true
	}
	rows, err := tx.QueryContext(ctx, `SELECT field FROM json_schema.history_fields WHERE generation_id=$1 AND field_id=ANY($2) ORDER BY field_id`, id, ids)
	if err != nil {
		return g, err
	}
	defer rows.Close()
	for rows.Next() {
		var b []byte
		var f jsonprofile.Field
		if err = rows.Scan(&b); err != nil {
			return schemacatalog.Generation{}, err
		}
		if json.Unmarshal(b, &f) != nil || !wanted[f.ID] {
			return schemacatalog.Generation{}, schemacatalog.ErrNotReady
		}
		delete(wanted, f.ID)
		f.Examples = nil
		g.Profile.Fields = append(g.Profile.Fields, f)
	}
	if err = rows.Err(); err != nil {
		return schemacatalog.Generation{}, err
	}
	if err = rows.Close(); err != nil {
		return schemacatalog.Generation{}, err
	}
	if len(wanted) > 0 {
		return schemacatalog.Generation{}, schemacatalog.ErrField
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.Generation{}, err
	}
	return g, nil
}

func (r *Repository) PruneGenerations(ctx context.Context, limit int) error {
	if limit < 1 || limit > 64 {
		return schemacatalog.ErrSearch
	}
	// Row locks serialize cleanup with retention renewal; locked generations are
	// skipped, not waited on. Fields cascade; active SQL readers retain MVCC visibility.
	_, err := r.db.ExecContext(ctx, `WITH expired AS (SELECT id FROM json_schema.history WHERE namespace=$1 AND until_at<=clock_timestamp() ORDER BY until_at,id LIMIT $2 FOR UPDATE SKIP LOCKED) DELETE FROM json_schema.history h USING expired e WHERE h.id=e.id`, r.namespace, limit)
	if err != nil {
		return err
	}
	return r.PruneFieldState(ctx)
}

var _ schemacatalog.History = (*Repository)(nil)
