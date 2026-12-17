package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (r *Repository) CompoundSuggestions(ctx context.Context, c jsonprofile.Collection, d schemacatalog.RelationDefinition) (out schemacatalog.CompoundSuggestions, err error) {
	if d.Validate(c.TenantID) != nil || d.Left.Collection != c.CollectionID {
		return out, schemacatalog.ErrSearch
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var pages [2][]schemacatalog.CompoundField
	var catalogIDs [2]int64
	var sources [2]string
	var populations [2]int64
	for side, endpoint := range []schemacatalog.RelationEndpoint{d.Left, d.Right} {
		g, id, e := r.readHeader(ctx, tx, jsonprofile.Collection{TenantID: c.TenantID, CollectionID: endpoint.Collection})
		if e != nil {
			return out, e
		}
		if g.Revision != endpoint.Generation {
			return out, schemacatalog.ErrConflict
		}
		if g.Require(g.Profile.Source) != nil {
			return out, schemacatalog.ErrNotReady
		}
		var version int
		if e = tx.QueryRowContext(ctx, `SELECT discovery_version FROM json_schema.current WHERE catalog_id=$1`, id).Scan(&version); e != nil {
			return out, e
		}
		if version != jsonprofile.DiscoveryVersion {
			return out, schemacatalog.ErrNotReady
		}
		catalogIDs[side] = id
		sources[side] = g.Profile.Source.Snapshot
		populations[side] = g.Profile.RecordsSeen
	}
	used := [2][]string{}
	for _, pair := range d.Pairs {
		used[0] = append(used[0], schemacatalog.KeyFields(pair.Left, pair.LeftTransform)...)
		used[1] = append(used[1], schemacatalog.KeyFields(pair.Right, pair.RightTransform)...)
	}
	// Expand only private schema signatures for these two exact generations.
	// Pairing their hashes before hydration avoids the old arbitrary first-64
	// field page and never reads records or computes a whole-catalog Cartesian
	// product. Independent 32/16/16 context, population and small-domain ranks
	// keep the union at 64 while preventing either sparse contextual decoys or
	// differently named complete components from monopolizing/collapsing the
	// bounded page.
	rows, err := tx.QueryContext(ctx, `WITH left_hashes AS MATERIALIZED (
 SELECT d.field_id,d.context_key,d.signature->>'kind' kind,
  COALESCE((f.field->>'documents')::bigint,0) documents,h.hash
 FROM json_schema.discovery_fields d
 JOIN json_schema.fields f ON f.catalog_id=d.catalog_id AND f.field_id=d.field_id
 CROSS JOIN LATERAL jsonb_array_elements_text(d.signature->'hashes') h(hash)
 WHERE d.catalog_id=$1 AND NOT(d.field_id=ANY($3::text[]))
 AND COALESCE(d.signature->>'standalone_exclusion','')=''
 AND COALESCE(jsonb_array_length(f.field->'array_ancestors'),0)=0
), right_hashes AS MATERIALIZED (
 SELECT d.field_id,d.context_key,d.signature->>'kind' kind,
  COALESCE((f.field->>'documents')::bigint,0) documents,h.hash
 FROM json_schema.discovery_fields d
 JOIN json_schema.fields f ON f.catalog_id=d.catalog_id AND f.field_id=d.field_id
 CROSS JOIN LATERAL jsonb_array_elements_text(d.signature->'hashes') h(hash)
 WHERE d.catalog_id=$2 AND NOT(d.field_id=ANY($4::text[]))
 AND COALESCE(d.signature->>'standalone_exclusion','')=''
 AND COALESCE(jsonb_array_length(f.field->'array_ancestors'),0)=0
), pairs AS (
 SELECT l.field_id left_field,r.field_id right_field,
  bool_or(l.context_key<>'' AND l.context_key=r.context_key) context_aligned,
  CASE WHEN $6::bigint>0 AND $7::bigint>0
    AND max(l.documents) BETWEEN 0 AND $6::bigint
    AND max(r.documents) BETWEEN 0 AND $7::bigint
   THEN LEAST(max(l.documents)::numeric/$6::numeric,max(r.documents)::numeric/$7::numeric)
   ELSE 0 END population_floor,
  count(*) matched
 FROM left_hashes l JOIN right_hashes r USING(kind,hash)
 GROUP BY l.field_id,r.field_id HAVING count(*)>=2
), ranked AS (
 SELECT pairs.*,
  row_number() OVER (ORDER BY context_aligned DESC,population_floor DESC,matched,left_field,right_field) context_rank,
  row_number() OVER (ORDER BY population_floor DESC,context_aligned DESC,matched,left_field,right_field) population_rank,
  row_number() OVER (ORDER BY matched,population_floor DESC,context_aligned DESC,left_field,right_field) domain_rank,
  count(*) OVER () total_pairs
 FROM pairs
)
SELECT left_field,right_field,total_pairs FROM ranked
WHERE context_rank<=$5 OR population_rank<=$8 OR domain_rank<=$8
ORDER BY context_aligned DESC,population_floor DESC,matched,left_field,right_field`, catalogIDs[0], catalogIDs[1], used[0], used[1], schemacatalog.CompoundFieldBudget/2, populations[0], populations[1], schemacatalog.CompoundFieldBudget/4)
	if err != nil {
		return out, err
	}
	var ids [2][]string
	seen := [2]map[string]bool{{}, {}}
	var totalPairs int64
	pairRows := 0
	for rows.Next() {
		var pair [2]string
		if err = rows.Scan(&pair[0], &pair[1], &totalPairs); err != nil {
			rows.Close()
			return out, err
		}
		pairRows++
		if pairRows > schemacatalog.CompoundFieldBudget {
			rows.Close()
			return out, schemacatalog.ErrNotReady
		}
		for side := range pair {
			if !seen[side][pair[side]] {
				seen[side][pair[side]] = true
				ids[side] = append(ids[side], pair[side])
			}
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	truncated := totalPairs > int64(pairRows)
	for side := range ids {
		if len(ids[side]) == 0 {
			continue
		}
		rows, e := tx.QueryContext(ctx, `SELECT f.field,d.signature,d.context_key
FROM unnest($2::text[]) WITH ORDINALITY wanted(field_id,ordinal)
JOIN json_schema.discovery_fields d ON d.catalog_id=$1 AND d.field_id=wanted.field_id
JOIN json_schema.fields f ON f.catalog_id=d.catalog_id AND f.field_id=d.field_id
ORDER BY wanted.ordinal`, catalogIDs[side], ids[side])
		if e != nil {
			return out, e
		}
		for rows.Next() {
			var fb, sb []byte
			var contextKey string
			if e = rows.Scan(&fb, &sb, &contextKey); e != nil {
				rows.Close()
				return out, e
			}
			f := schemacatalog.CompoundField{ContextKey: contextKey}
			if json.Unmarshal(fb, &f.Field) != nil || json.Unmarshal(sb, &f.Signature) != nil {
				rows.Close()
				return out, schemacatalog.ErrNotReady
			}
			f.Field.Examples = nil
			pages[side] = append(pages[side], f)
		}
		if e = rows.Err(); e != nil {
			rows.Close()
			return out, e
		}
		if e = rows.Close(); e != nil {
			return out, e
		}
		if len(pages[side]) != len(ids[side]) {
			return out, schemacatalog.ErrNotReady
		}
	}
	out, err = schemacatalog.SuggestCompound(c.TenantID, d, pages[0], pages[1], populations[0], populations[1])
	if err != nil {
		return schemacatalog.CompoundSuggestions{}, err
	}
	out.LeftSource, out.RightSource = sources[0], sources[1]
	out.Truncated = out.Truncated || truncated
	if err = tx.Commit(); err != nil {
		return schemacatalog.CompoundSuggestions{}, err
	}
	return out, nil
}
