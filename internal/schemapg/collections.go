package schemapg

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"jsonstorage/internal/schemacatalog"
)

func (r *Repository) Collections(ctx context.Context, tenant string, s schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
	if err := s.Validate(tenant); err != nil {
		return schemacatalog.CollectionPage{}, err
	}
	args := []any{r.namespace, tenant, s.AfterCollection, s.Limit + 1}
	query := `SELECT c.collection,c.revision,COALESCE(t.tags,'[]'::jsonb),COALESCE(t.revision,0) FROM json_schema.current c
LEFT JOIN json_schema.collection_tags t ON t.namespace=c.namespace AND t.tenant=c.tenant AND t.collection=c.collection
WHERE c.namespace=$1 AND c.tenant=$2 AND c.collection > $3 COLLATE "C"`
	if len(s.Tags) > 0 {
		tags, _ := schemacatalog.NormalizeCollectionTags(s.Tags)
		raw, _ := json.Marshal(tags)
		args = append(args, raw)
		query += fmt.Sprintf(` AND t.tags @> $%d::jsonb`, len(args))
	}
	if s.ExactCollection != "" {
		args = append(args, s.ExactCollection)
		query += fmt.Sprintf(` AND c.collection=$%d`, len(args))
	}
	if s.Text != "" {
		args = append(args, strings.ToLower(s.Text))
		query += fmt.Sprintf(` AND strpos(lower(c.collection),$%d)>0`, len(args))
	}
	if s.FieldText != "" {
		args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(s.FieldText))+"%")
		query += fmt.Sprintf(` AND EXISTS (SELECT 1 FROM json_schema.fields f WHERE f.catalog_id=c.catalog_id AND f.search LIKE $%d ESCAPE '\')`, len(args))
	}
	if s.DescriptionText != "" {
		args = append(args, "%"+strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(s.DescriptionText))+"%", r.discoveryScope(tenant))
		// Explicit scope membership excludes tenant-wide prose. EXISTS avoids
		// duplicate candidates when several matching notes describe one collection.
		// Existing meaning text/scope indexes serve this metadata-only lookup.
		query += fmt.Sprintf(` AND EXISTS (SELECT 1 FROM json_schema.meaning m
WHERE m.scope=$%d AND m.namespace=c.namespace AND m.tenant=c.tenant
AND m.kind='description' AND NOT m.deleted AND m.collections @> ARRAY[c.collection]::text[]
AND lower(m.document->>'text') LIKE $%d ESCAPE '\')`, len(args), len(args)-1)
	}
	query += ` ORDER BY c.collection COLLATE "C" LIMIT $4`
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return schemacatalog.CollectionPage{}, err
	}
	defer rows.Close()
	out := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{}, Coverage: "published_schemas_only", Freshness: "unchecked"}
	for rows.Next() {
		var entry schemacatalog.CollectionEntry
		var raw []byte
		if err := rows.Scan(&entry.Collection, &entry.Generation, &raw, &entry.TagsRevision); err != nil {
			return schemacatalog.CollectionPage{}, err
		}
		if err := json.Unmarshal(raw, &entry.Tags); err != nil {
			return schemacatalog.CollectionPage{}, err
		}
		if len(out.Collections) == s.Limit {
			out.NextCollection = out.Collections[len(out.Collections)-1].Collection
			break
		}
		out.Collections = append(out.Collections, entry)
	}
	if err := rows.Err(); err != nil {
		return schemacatalog.CollectionPage{}, err
	}
	return out, nil
}

var _ schemacatalog.CollectionReader = (*Repository)(nil)
