package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Keep arbitrarily long permitted paths out of B-tree entries. A 512-byte
// prefix is a seek key only; the full C-collated path breaks ties and fences the
// cursor. It is never used as field identity or silently truncated metadata.
func pathPrefix(path string) []byte {
	b := []byte(path)
	if len(b) > 512 {
		b = b[:512]
	}
	return b
}

func indexPayload(p jsonprofile.Summary) ([]byte, []byte, error) {
	type entry struct {
		Field  jsonprofile.Field `json:"field"`
		Search string            `json:"search"`
	}
	if p.Range != nil || len(p.Fields) > 2048 {
		return nil, nil, schemacatalog.ErrNotReady
	}
	entries := make([]entry, 0, len(p.Fields))
	ids := map[string]bool{}
	for i, f := range p.Fields {
		if len(f.ID) == 0 || len(f.ID) > 128 || !utf8.ValidString(f.ID) || !utf8.ValidString(f.Path) || strings.ContainsRune(f.ID+f.Path, 0) || len(f.Path) == 0 || len(f.Path) > 4096 || ids[f.ID] || (i > 0 && p.Fields[i-1].Path >= f.Path) {
			return nil, nil, schemacatalog.ErrNotReady
		}
		ids[f.ID] = true
		entries = append(entries, entry{f, strings.ToLower(f.Path)})
	}
	p.Fields = nil
	header, err := json.Marshal(p)
	if err != nil || len(header) > 64<<10 {
		return nil, nil, schemacatalog.ErrNotReady
	}
	fields, err := json.Marshal(entries)
	if err != nil || len(fields) > 16<<20 {
		return nil, nil, schemacatalog.ErrNotReady
	}
	return header, fields, nil
}

func replaceFields(ctx context.Context, tx *sql.Tx, id int64, fields []byte) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM json_schema.fields WHERE catalog_id=$1 AND field_id NOT IN (SELECT e->'field'->>'field_id' FROM jsonb_array_elements($2::jsonb) e)`, id, fields); err != nil {
		return err
	}
	return insertFields(ctx, tx, id, fields)
}

func insertFields(ctx context.Context, tx *sql.Tx, id int64, fields []byte) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO json_schema.fields(catalog_id,field_id,path,path_prefix,search,types,field)
SELECT $1, e->'field'->>'field_id', e->'field'->>'path',
 substring(convert_to(e->'field'->>'path','UTF8') from 1 for 512),
 e->>'search', e->'field'->'types', e->'field'
FROM jsonb_array_elements($2::jsonb) e
ON CONFLICT(catalog_id,field_id) DO UPDATE SET path=excluded.path,path_prefix=excluded.path_prefix,search=excluded.search,types=excluded.types,field=excluded.field
WHERE fields.field IS DISTINCT FROM excluded.field`, id, fields)
	return err
}

func (r *Repository) backfill(ctx context.Context, g schemacatalog.Generation) error {
	header, fields, err := indexPayload(g.Profile)
	if err != nil {
		return err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id int64
	err = tx.QueryRowContext(ctx, `UPDATE json_schema.current SET header=$5 WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4 AND header IS NULL RETURNING catalog_id`, r.namespace, g.Profile.Source.TenantID, g.Profile.Source.CollectionID, g.Revision, header).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.ErrConflict
	}
	if err != nil {
		return err
	}
	if err = replaceFields(ctx, tx, id, fields); err != nil {
		return err
	}
	if err = replaceNavigation(ctx, tx, id, g.Profile); err != nil {
		return err
	}
	return tx.Commit()
}

type rowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (r *Repository) readHeader(ctx context.Context, db rowReader, c jsonprofile.Collection) (schemacatalog.Generation, int64, error) {
	var g schemacatalog.Generation
	if err := c.Validate(); err != nil {
		return g, 0, err
	}
	var b []byte
	var id int64
	err := db.QueryRowContext(ctx, `SELECT revision,catalog_id,header FROM json_schema.current WHERE namespace=$1 AND tenant=$2 AND collection=$3`, r.namespace, c.TenantID, c.CollectionID).Scan(&g.Revision, &id, &b)
	if errors.Is(err, sql.ErrNoRows) {
		return g, 0, schemacatalog.ErrNotFound
	}
	if err != nil {
		return g, 0, err
	}
	if len(b) == 0 || len(b) > 64<<10 || json.Unmarshal(b, &g.Profile) != nil || g.Profile.Source.Collection != c || len(g.Profile.Fields) != 0 {
		return schemacatalog.Generation{}, 0, schemacatalog.ErrNotReady
	}
	return g, id, nil
}

func (r *Repository) Header(ctx context.Context, c jsonprofile.Collection) (schemacatalog.Generation, error) {
	g, _, err := r.readHeader(ctx, r.db, c)
	return g, err
}

func (r *Repository) Search(ctx context.Context, c jsonprofile.Collection, s schemacatalog.Search) (schemacatalog.Page, error) {
	return r.search(ctx, c, s, false)
}

func (r *Repository) SearchCurrent(ctx context.Context, c jsonprofile.Collection, s schemacatalog.Search) (schemacatalog.Page, error) {
	if s.Revision != 0 {
		return schemacatalog.Page{}, schemacatalog.ErrSearch
	}
	return r.search(ctx, c, s, true)
}

func (r *Repository) search(ctx context.Context, c jsonprofile.Collection, s schemacatalog.Search, current bool) (schemacatalog.Page, error) {
	var out schemacatalog.Page
	validated := s
	if current {
		validated.Revision = 1
	}
	if err := validated.Validate(); err != nil {
		return out, err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	g, id, err := r.readHeader(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if !current && g.Revision != s.Revision {
		return out, schemacatalog.ErrConflict
	}
	if g.Profile.Version != jsonprofile.Version {
		return out, schemacatalog.ErrNotReady
	}
	// Literal LIKE escaping preserves the old Go substring semantics. pg_trgm
	// can accelerate selective text; short/nonselective text may scan this scope.
	args := []any{id, pathPrefix(s.AfterPath), s.AfterPath, s.Limit + 1}
	query := `SELECT field FROM json_schema.fields WHERE catalog_id=$1 AND path_prefix >= $2 AND path > $3 COLLATE "C"`
	if s.Text != "" {
		args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(s.Text))+"%")
		query += ` AND search LIKE $5 ESCAPE '\'`
	}
	if s.Type != "" {
		args = append(args, s.Type)
		query += fmt.Sprintf(" AND types ? $%d", len(args))
	}
	if len(s.AnyText) > 0 {
		var alternatives []string
		for _, term := range s.AnyText {
			args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(term))+"%")
			alternatives = append(alternatives, fmt.Sprintf(`search LIKE $%d ESCAPE '\'`, len(args)))
		}
		query += " AND (" + strings.Join(alternatives, " OR ") + ")"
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

func (r *Repository) Lookup(ctx context.Context, c jsonprofile.Collection, revision int64, ids []string) (schemacatalog.Generation, error) {
	if err := schemacatalog.ValidateLookup(revision, ids); err != nil {
		return schemacatalog.Generation{}, err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return schemacatalog.Generation{}, err
	}
	defer tx.Rollback()
	g, id, err := r.readHeader(ctx, tx, c)
	if err != nil {
		return schemacatalog.Generation{}, err
	}
	if revision != 0 && revision != g.Revision {
		return schemacatalog.Generation{}, schemacatalog.ErrConflict
	}
	if err := g.Require(g.Profile.Source); err != nil {
		return schemacatalog.Generation{}, err
	}
	wanted := map[string]bool{}
	for _, id := range ids {
		wanted[id] = true
	}
	if len(ids) > 0 {
		rows, err := tx.QueryContext(ctx, `SELECT field FROM json_schema.fields WHERE catalog_id=$1 AND field_id=ANY($2) ORDER BY field_id`, id, ids)
		if err != nil {
			return schemacatalog.Generation{}, err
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
			g.Profile.Fields = append(g.Profile.Fields, f)
		}
		if err = rows.Err(); err != nil {
			return schemacatalog.Generation{}, err
		}
		if err = rows.Close(); err != nil {
			return schemacatalog.Generation{}, err
		}
	}
	if len(wanted) != 0 {
		return schemacatalog.Generation{}, schemacatalog.ErrField
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.Generation{}, err
	}
	return g, nil
}

var _ schemacatalog.Catalog = (*Repository)(nil)
