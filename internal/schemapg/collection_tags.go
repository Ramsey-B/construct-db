package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// No schema-generation FK: callers can annotate before ingestion, and profiling
// must neither overwrite labels nor lock their row. Empty sets retain revision.
const collectionTagsDDL = `
CREATE TABLE IF NOT EXISTS json_schema.collection_tags (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), tags JSONB NOT NULL,
 actor TEXT NOT NULL,
 PRIMARY KEY(namespace,tenant,collection),
 CHECK(jsonb_typeof(tags)='array' AND jsonb_array_length(tags)<=64)
);
CREATE INDEX IF NOT EXISTS schema_collection_tags ON json_schema.collection_tags USING gin(tags jsonb_path_ops);
`

func (r *Repository) GetCollectionTags(ctx context.Context, c jsonprofile.Collection) (schemacatalog.CollectionTags, error) {
	out := schemacatalog.CollectionTags{Tags: []string{}}
	if err := c.Validate(); err != nil {
		return out, schemacatalog.ErrSearch
	}
	var raw []byte
	err := r.db.QueryRowContext(ctx, `SELECT revision,tags FROM json_schema.collection_tags WHERE namespace=$1 AND tenant=$2 AND collection=$3`, r.namespace, c.TenantID, c.CollectionID).Scan(&out.Revision, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out.Tags)
	return out, err
}

func (r *Repository) PutCollectionTags(ctx context.Context, c jsonprofile.Collection, actor string, in schemacatalog.CollectionTagsWrite) (schemacatalog.CollectionTags, error) {
	tags, err := schemacatalog.NormalizeCollectionTags(in.Tags)
	if err != nil || c.Validate() != nil || in.ExpectedRevision < 0 || actor == "" || len(actor) > 4096 {
		return schemacatalog.CollectionTags{}, schemacatalog.ErrSearch
	}
	raw, _ := json.Marshal(tags)
	out := schemacatalog.CollectionTags{Tags: tags}
	if in.ExpectedRevision == 0 {
		err = r.db.QueryRowContext(ctx, `INSERT INTO json_schema.collection_tags(namespace,tenant,collection,revision,tags,actor) VALUES($1,$2,$3,1,$4::jsonb,$5) ON CONFLICT DO NOTHING RETURNING revision`, r.namespace, c.TenantID, c.CollectionID, raw, actor).Scan(&out.Revision)
	} else {
		err = r.db.QueryRowContext(ctx, `UPDATE json_schema.collection_tags SET tags=$4::jsonb,actor=$5,revision=revision+1 WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$6 RETURNING revision`, r.namespace, c.TenantID, c.CollectionID, raw, actor, in.ExpectedRevision).Scan(&out.Revision)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.CollectionTags{}, schemacatalog.ErrConflict
	}
	return out, err
}

var _ schemacatalog.CollectionTagStore = (*Repository)(nil)
