package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (r *Repository) ContextRelationships(ctx context.Context, c jsonprofile.Collection, field string, in schemacatalog.RelationshipContextSearch) (out schemacatalog.RelationshipContextPage, err error) {
	out.Coverage = "matching_leaf_names_only_not_exhaustive"
	out.Candidates = []schemacatalog.RelationshipCandidate{}
	if c.Validate() != nil || schemacatalog.ValidateLookup(in.Generation, []string{field}) != nil || in.Limit < 1 || in.Limit > 32 {
		return out, schemacatalog.ErrSearch
	}
	after := schemacatalog.RelationshipContextCursor{}
	if in.After != nil {
		after = *in.After
		if after.Catalog < 1 || len(after.Field) == 0 || len(after.Field) > 128 {
			return out, schemacatalog.ErrSearch
		}
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	l, id, err := r.readHeader(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if l.Revision != in.Generation {
		return out, schemacatalog.ErrConflict
	}
	if l.Require(l.Profile.Source) != nil {
		return out, schemacatalog.ErrNotReady
	}
	var version int
	var key string
	var raw, signature []byte
	err = tx.QueryRowContext(ctx, `SELECT c.discovery_version,COALESCE(d.context_key,''),f.field,COALESCE(d.signature,'null'::jsonb)
FROM json_schema.current c JOIN json_schema.fields f USING(catalog_id)
LEFT JOIN json_schema.discovery_fields d USING(catalog_id,field_id)
WHERE c.catalog_id=$1 AND f.field_id=$2`, id, field).Scan(&version, &key, &raw, &signature)
	if errors.Is(err, sql.ErrNoRows) {
		return out, schemacatalog.ErrField
	}
	if err != nil {
		return out, err
	}
	if version != jsonprofile.DiscoveryVersion {
		return out, schemacatalog.ErrNotReady
	}
	if key == "" {
		return out, tx.Commit()
	}
	var lf jsonprofile.Field
	if json.Unmarshal(raw, &lf) != nil || schemacatalog.RelationshipContextKey(lf) != key {
		return out, schemacatalog.ErrNotReady
	}
	var ls jsonprofile.DiscoverySignature
	if json.Unmarshal(signature, &ls) != nil {
		return out, schemacatalog.ErrNotReady
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.catalog_id,c.revision,c.header,f.field,d.signature
FROM json_schema.discovery_fields d JOIN json_schema.current c USING(catalog_id)
JOIN json_schema.fields f USING(catalog_id,field_id)
WHERE d.context_scope=$1 AND d.context_key=$2 AND d.context_key<>''
AND c.namespace=$3 AND c.tenant=$4 AND c.catalog_id<>$5 AND c.discovery_version=$6
AND (d.catalog_id,d.field_id)>($7,$8)
ORDER BY d.catalog_id,d.field_id LIMIT $9`, r.discoveryScope(c.TenantID), key, r.namespace, c.TenantID, id, jsonprofile.DiscoveryVersion, after.Catalog, after.Field, in.Limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	var last schemacatalog.RelationshipContextCursor
	scanned := 0
	for rows.Next() {
		var right schemacatalog.Generation
		var catalog int64
		var header, fb, sb []byte
		if err = rows.Scan(&catalog, &right.Revision, &header, &fb, &sb); err != nil {
			return out, err
		}
		var rf jsonprofile.Field
		if json.Unmarshal(header, &right.Profile) != nil || json.Unmarshal(fb, &rf) != nil || right.Profile.Source.TenantID != c.TenantID || right.Require(right.Profile.Source) != nil || schemacatalog.RelationshipContextKey(rf) != key {
			return out, schemacatalog.ErrNotReady
		}
		if scanned == in.Limit {
			out.Next = &last
			break
		}
		scanned++
		last = schemacatalog.RelationshipContextCursor{Catalog: catalog, Field: rf.ID}
		var rs jsonprofile.DiscoverySignature
		if json.Unmarshal(sb, &rs) != nil {
			return out, schemacatalog.ErrNotReady
		}
		// Complete unsampled hashes retain every typed distinct value. Disjoint
		// sets cannot join (hash collisions can only cause extra investigation).
		// Missing/sampled/incomplete evidence is unknown, never a negative.
		if l.Profile.Complete && right.Profile.Complete && l.Profile.RecordsSeen == l.Profile.RecordsProfiled && right.Profile.RecordsSeen == right.Profile.RecordsProfiled &&
			lf.Cardinality.Coverage == "complete" && rf.Cardinality.Coverage == "complete" && ls.FieldID == lf.ID && rs.FieldID == rf.ID && completeDomainsDisjoint(ls, rs) {
			continue
		}
		// No overlap numbers are invented from a name match. This port returns
		// endpoints for investigation; the value measurement runs separately.
		out.Candidates = append(out.Candidates, schemacatalog.RelationshipCandidate{State: "investigate", Left: relationshipField(l, lf), Right: relationshipField(right, rf)})
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	rows.Close()
	return out, tx.Commit()
}

func completeDomainsDisjoint(a, b jsonprofile.DiscoverySignature) bool {
	if !a.Valid() || !b.Valid() || a.Sampled || b.Sampled || a.Kind != b.Kind {
		return false
	}
	i, j := 0, 0
	for i < len(a.Hashes) && j < len(b.Hashes) {
		if a.Hashes[i] == b.Hashes[j] {
			return false
		}
		if a.Hashes[i] < b.Hashes[j] {
			i++
		} else {
			j++
		}
	}
	return true
}

var _ schemacatalog.RelationshipContextReader = (*Repository)(nil)
