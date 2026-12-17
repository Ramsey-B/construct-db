package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const meaningDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.meaning (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 kind TEXT NOT NULL, id TEXT COLLATE "C" NOT NULL, revision BIGINT NOT NULL CHECK(revision>0),
 document JSONB NOT NULL, deleted BOOLEAN NOT NULL DEFAULT false,
 collections TEXT[] NOT NULL, field TEXT NOT NULL,
 PRIMARY KEY(scope,kind,id), CHECK(octet_length(document::text)<=65536)
);
CREATE INDEX IF NOT EXISTS meaning_collections ON json_schema.meaning USING gin(collections);
CREATE INDEX IF NOT EXISTS meaning_description_text ON json_schema.meaning USING gin(lower(document->>'text') gin_trgm_ops) WHERE kind='description' AND NOT deleted;
CREATE INDEX IF NOT EXISTS meaning_description_field ON json_schema.meaning(scope,field,id) WHERE kind='description' AND NOT deleted;
CREATE TABLE IF NOT EXISTS json_schema.description_revisions (
 scope BYTEA PRIMARY KEY, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0)
);
`

func (r *Repository) GetRelations(ctx context.Context, tenant string, ids []string) ([]schemacatalog.DeclaredRelation, error) {
	if len(ids) < 1 || len(ids) > 32 || (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil {
		return nil, schemacatalog.ErrSearch
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !schemacatalog.ValidMeaningID(id) || seen[id] {
			return nil, schemacatalog.ErrSearch
		}
		seen[id] = true
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id,document FROM json_schema.meaning WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND kind='relation' AND id=ANY($4) ORDER BY id COLLATE "C"`, r.discoveryScope(tenant), r.namespace, tenant, ids)
	if err != nil {
		return nil, err
	}
	byID := map[string]schemacatalog.DeclaredRelation{}
	for rows.Next() {
		var id string
		var b []byte
		if err = rows.Scan(&id, &b); err != nil {
			rows.Close()
			return nil, err
		}
		var d schemacatalog.DeclaredRelation
		if err = json.Unmarshal(b, &d); err != nil {
			rows.Close()
			return nil, err
		}
		byID[id] = d
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT id,revision,state,input_revision,payload,updated_at
FROM json_schema.automatic_relationships
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND state IN ('system_verified','system_inferred') AND id=ANY($4)
ORDER BY id COLLATE "C"`, r.discoveryScope(tenant), r.namespace, tenant, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var record schemacatalog.AutomaticRelationshipRecord
		var raw []byte
		if err = rows.Scan(&id, &record.Revision, &record.State, &record.InputRevision, &raw, &record.UpdatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		if _, explicit := byID[id]; explicit {
			continue
		}
		revision, inputRevision, updatedAt, state := record.Revision, record.InputRevision, record.UpdatedAt, record.State
		if json.Unmarshal(raw, &record) != nil {
			rows.Close()
			return nil, schemacatalog.ErrNotReady
		}
		record.ID, record.Revision, record.State = id, revision, state
		record.InputRevision, record.UpdatedAt = inputRevision, updatedAt
		byID[id] = schemacatalog.DeclaredRelation{
			ID: id, Revision: record.Revision, State: record.State,
			Definition: record.Evidence.Definition, Bindings: record.Bindings,
			Actor: "system", Inference: record.Evidence.Inference,
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	out := make([]schemacatalog.DeclaredRelation, 0, len(ids))
	for _, id := range ids {
		if d, ok := byID[id]; ok {
			out = append(out, d)
		}
	}
	if len(out) != len(ids) {
		return nil, schemacatalog.ErrNotFound
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *Repository) getMeaning(ctx context.Context, tenant, kind, id string) ([]byte, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil || !schemacatalog.ValidMeaningID(id) {
		return nil, schemacatalog.ErrSearch
	}
	var b []byte
	e := r.db.QueryRowContext(ctx, `SELECT document FROM json_schema.meaning WHERE scope=$1 AND kind=$2 AND id=$3 AND namespace=$4 AND tenant=$5`, r.discoveryScope(tenant), kind, id, r.namespace, tenant).Scan(&b)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, schemacatalog.ErrNotFound
	}
	return b, e
}
func (r *Repository) saveMeaning(ctx context.Context, tenant, kind, id string, expected int64, doc any, collections []string, field string, deleted bool) error {
	if expected < 0 || expected == int64(^uint64(0)>>1) {
		return schemacatalog.ErrSearch
	}
	b, e := json.Marshal(doc)
	if e != nil || len(b) > 60<<10 {
		return schemacatalog.ErrSearch
	}
	if collections == nil {
		collections = []string{}
	}
	var revision int64
	tx, e := r.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var oldCollections []string
	shadowAutomatic := false
	if kind == "relation" && expected > 0 {
		var old []byte
		e = tx.QueryRowContext(ctx, `SELECT array_to_json(collections) FROM json_schema.meaning WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND kind=$4 AND id=$5 FOR UPDATE`, r.discoveryScope(tenant), r.namespace, tenant, kind, id).Scan(&old)
		if errors.Is(e, sql.ErrNoRows) {
			// A caller may revoke a system edge without first copying it into
			// user meaning. Lock/CAS the automatic revision, then create a durable
			// user tombstone at a strictly newer revision in this transaction.
			d, ok := doc.(schemacatalog.DeclaredRelation)
			if !ok || d.State != "revoked" {
				return schemacatalog.ErrConflict
			}
			var raw []byte
			e = tx.QueryRowContext(ctx, `SELECT payload FROM json_schema.automatic_relationships WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND id=$4 AND revision=$5 AND state IN ('system_verified','system_inferred') FOR UPDATE`, r.discoveryScope(tenant), r.namespace, tenant, id, expected).Scan(&raw)
			if errors.Is(e, sql.ErrNoRows) {
				return schemacatalog.ErrConflict
			}
			if e != nil {
				return e
			}
			var record schemacatalog.AutomaticRelationshipRecord
			if json.Unmarshal(raw, &record) != nil {
				return schemacatalog.ErrNotReady
			}
			left, _ := json.Marshal(d.Definition)
			right, _ := json.Marshal(record.Evidence.Definition)
			if string(left) != string(right) {
				return schemacatalog.ErrConflict
			}
			old, _ = json.Marshal(collections)
			shadowAutomatic = true
		}
		if e != nil {
			return e
		}
		if json.Unmarshal(old, &oldCollections) != nil {
			return schemacatalog.ErrNotReady
		}
	}
	if shadowAutomatic {
		e = tx.QueryRowContext(ctx, `INSERT INTO json_schema.meaning(scope,namespace,tenant,kind,id,revision,document,collections,field,deleted) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT DO NOTHING RETURNING revision`, r.discoveryScope(tenant), r.namespace, tenant, kind, id, expected+1, b, collections, field, deleted).Scan(&revision)
	} else if expected == 0 {
		e = tx.QueryRowContext(ctx, `INSERT INTO json_schema.meaning(scope,namespace,tenant,kind,id,revision,document,collections,field,deleted) VALUES($1,$2,$3,$4,$5,1,$6,$7,$8,$9) ON CONFLICT DO NOTHING RETURNING revision`, r.discoveryScope(tenant), r.namespace, tenant, kind, id, b, collections, field, deleted).Scan(&revision)
	} else {
		e = tx.QueryRowContext(ctx, `UPDATE json_schema.meaning SET revision=revision+1,document=$7,collections=$8,field=$9,deleted=$10 WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND kind=$4 AND id=$5 AND revision=$6 RETURNING revision`, r.discoveryScope(tenant), r.namespace, tenant, kind, id, expected, b, collections, field, deleted).Scan(&revision)
	}
	if errors.Is(e, sql.ErrNoRows) {
		return schemacatalog.ErrConflict
	}
	if e != nil {
		return e
	}
	if kind == "description" {
		// This small counter serializes description edits only, not record writes.
		_, e = tx.ExecContext(ctx, `INSERT INTO json_schema.description_revisions(scope,namespace,tenant,revision) VALUES($1,$2,$3,1) ON CONFLICT(scope) DO UPDATE SET revision=description_revisions.revision+1`, r.discoveryScope(tenant), r.namespace, tenant)
		if e != nil {
			return e
		}
		// Expert descriptions are high-signal discovery inputs. Put their scoped
		// collections on a separate fair-scheduled semantic lane so a late useful
		// collection does not wait behind every undescribed catalog entry. A
		// collection-level expert description also makes generated enrichment for
		// that same revision redundant. Model proposals remain unprivileged and
		// still pass exact protected-data validation.
		if description, ok := doc.(schemacatalog.Description); ok && !description.Generated && !deleted && len(collections) > 0 {
			for _, collection := range collections {
				if description.Scope.Field == "" {
					_, e = tx.ExecContext(ctx, `UPDATE json_schema.background_jobs SET state='canceled',
last_error=CASE WHEN state='leased' THEN 'superseded after claim by expert description'
 ELSE 'superseded before claim by expert description' END,
lease_token='',lease_until=NULL,updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND target=$3 AND kind IN ('semantic_enrichment','semantic_relationship_explore')
 AND state IN ('pending','leased','retry','checkpoint')`, r.namespace, tenant, collection)
					if e != nil {
						return e
					}
				}
				var fingerprint string
				e = tx.QueryRowContext(ctx, `SELECT semantic_fingerprint FROM json_schema.current
WHERE namespace=$1 AND tenant=$2 AND collection=$3`, r.namespace, tenant, collection).Scan(&fingerprint)
				if errors.Is(e, sql.ErrNoRows) {
					continue
				}
				if e != nil {
					return e
				}
				inputs := []backgroundwork.Revision{
					{Name: "fingerprint", Value: fingerprint},
					{Name: "description", Value: fmt.Sprintf("%s:%d", id, revision)},
				}
				if e = r.enqueueSemanticRelationshipTx(ctx, tx, tenant, collection, "semantic_relationship_guided", inputs, 32, time.Now()); e != nil {
					return e
				}
			}
		}
	}
	if kind == "relation" {
		for _, cols := range [][]string{collections, oldCollections} {
			if len(cols) == 0 {
				continue
			}
			if len(cols) != 2 {
				return schemacatalog.ErrNotReady
			}
			var result sql.Result
			result, e = tx.ExecContext(ctx, `INSERT INTO json_schema.declaration_fences(scope,namespace,tenant,pair,collections) VALUES($1,$2,$3,$4,$5) ON CONFLICT(scope,pair) DO UPDATE SET pair=EXCLUDED.pair WHERE declaration_fences.namespace=EXCLUDED.namespace AND declaration_fences.tenant=EXCLUDED.tenant`, r.discoveryScope(tenant), r.namespace, tenant, pairDigest(cols[0], cols[1]), cols)
			if e != nil {
				return e
			}
			if n, e := result.RowsAffected(); e != nil {
				return e
			} else if n != 1 {
				return schemacatalog.ErrConflict
			}
		}
	}
	return tx.Commit()
}
func (r *Repository) GetDescription(ctx context.Context, tenant, id string) (schemacatalog.Description, error) {
	var d schemacatalog.Description
	b, e := r.getMeaning(ctx, tenant, "description", id)
	if e != nil {
		return d, e
	}
	if json.Unmarshal(b, &d) != nil || d.ID != id || d.Revision < 1 || d.Validate(tenant) != nil {
		return d, schemacatalog.ErrNotReady
	}
	return d, nil
}
func (r *Repository) SaveDescription(ctx context.Context, tenant string, expected int64, d schemacatalog.Description) (schemacatalog.Description, error) {
	if d.Generated || strings.HasPrefix(d.ID, "generated.") {
		return d, schemacatalog.ErrSearch
	}
	if e := d.Validate(tenant); e != nil {
		return d, e
	}
	d.Revision = expected + 1
	d.UpdatedAt = time.Now().UTC()
	e := r.saveMeaning(ctx, tenant, "description", d.ID, expected, d, d.Scope.Collections, d.Scope.Field, d.Deleted)
	return d, e
}

func (r *Repository) SaveGeneratedDescription(ctx context.Context, tenant string, expected int64, d schemacatalog.Description) (schemacatalog.Description, error) {
	if !d.Generated || expected < 0 || d.Deleted {
		return d, schemacatalog.ErrSearch
	}
	if e := d.Validate(tenant); e != nil {
		return d, e
	}
	d.Revision = expected + 1
	d.UpdatedAt = time.Now().UTC()
	e := r.saveMeaning(ctx, tenant, "description", d.ID, expected, d, d.Scope.Collections, d.Scope.Field, false)
	return d, e
}
func (r *Repository) SearchDescriptions(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	return r.searchDescriptions(ctx, tenant, in, []string{in.Text})
}

func (r *Repository) SearchDescriptionTerms(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch, terms []string) (schemacatalog.DescriptionPage, error) {
	if in.Text != "" || !schemacatalog.ValidDescriptionTerms(terms) {
		return schemacatalog.DescriptionPage{}, schemacatalog.ErrSearch
	}
	return r.searchDescriptions(ctx, tenant, in, terms)
}

func (r *Repository) searchDescriptions(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch, terms []string) (schemacatalog.DescriptionPage, error) {
	out := schemacatalog.DescriptionPage{Descriptions: []schemacatalog.Description{}}
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: in.Collection}).Validate() != nil || in.Revision < 0 || len(in.Text) > 256 || !validDescriptionText(in.Text) || in.Limit < 1 || in.Limit > 100 || (in.AfterID != "" && !schemacatalog.ValidMeaningID(in.AfterID)) || (in.IncludeFields && in.Field != "") || schemacatalog.ValidateLookup(0, []string{in.Field}) != nil && in.Field != "" {
		return out, schemacatalog.ErrSearch
	}
	tx, e := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if e != nil {
		return out, e
	}
	defer tx.Rollback()
	out.Revision, e = r.descriptionRevision(ctx, tx, tenant)
	if e != nil {
		return out, e
	}
	if in.Revision > 0 && in.Revision != out.Revision {
		return out, schemacatalog.ErrConflict
	}
	args := []any{r.discoveryScope(tenant), r.namespace, tenant, in.Collection, in.Field, in.AfterID, in.Limit + 1, in.IncludeFields}
	filters := make([]string, 0, len(terms))
	for _, term := range terms {
		pattern := "%" + strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(strings.ToLower(term)) + "%"
		args = append(args, pattern)
		filters = append(filters, fmt.Sprintf(`lower((document->>'text')||' '||COALESCE(document->>'aliases','')) LIKE $%d ESCAPE '\'`, len(args)))
	}
	rows, e := tx.QueryContext(ctx, `SELECT document FROM json_schema.meaning WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND kind='description' AND NOT deleted AND (collections='{}'::text[] OR collections @> ARRAY[$4]::text[]) AND (field='' OR field=$5 OR $8) AND id>$6 COLLATE "C" AND (`+strings.Join(filters, " OR ")+`) ORDER BY id LIMIT $7`, args...)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	for rows.Next() {
		if len(out.Descriptions) == in.Limit {
			out.NextID = out.Descriptions[len(out.Descriptions)-1].ID
			break
		}
		var b []byte
		var d schemacatalog.Description
		if e = rows.Scan(&b); e != nil {
			return out, e
		}
		if json.Unmarshal(b, &d) != nil || d.Revision < 1 || d.Deleted || d.Validate(tenant) != nil {
			return out, schemacatalog.ErrNotReady
		}
		out.Descriptions = append(out.Descriptions, d)
	}
	if e = rows.Err(); e != nil {
		return out, e
	}
	if e = rows.Close(); e != nil {
		return out, e
	}
	return out, tx.Commit()
}

func validDescriptionText(text string) bool {
	return !strings.ContainsRune(text, 0) && utf8.ValidString(text)
}
func (r *Repository) descriptionRevision(ctx context.Context, db rowReader, tenant string) (int64, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil {
		return 0, schemacatalog.ErrSearch
	}
	var revision int64
	err := db.QueryRowContext(ctx, `SELECT COALESCE((SELECT revision FROM json_schema.description_revisions WHERE scope=$1 AND namespace=$2 AND tenant=$3),0)`, r.discoveryScope(tenant), r.namespace, tenant).Scan(&revision)
	return revision, err
}
func (r *Repository) DescriptionRevision(ctx context.Context, tenant string) (int64, error) {
	return r.descriptionRevision(ctx, r.db, tenant)
}
func (r *Repository) GetRelation(ctx context.Context, tenant, id string) (schemacatalog.DeclaredRelation, error) {
	var d schemacatalog.DeclaredRelation
	b, e := r.getMeaning(ctx, tenant, "relation", id)
	if errors.Is(e, schemacatalog.ErrNotFound) {
		records, automaticErr := r.GetAutomaticRelationships(ctx, tenant, []string{id})
		if automaticErr != nil {
			return d, automaticErr
		}
		if len(records) != 1 || !schemacatalog.ExecutableRelationState(records[0].State) {
			return d, schemacatalog.ErrNotFound
		}
		record := records[0]
		return schemacatalog.DeclaredRelation{
			ID: record.ID, Revision: record.Revision, State: record.State,
			Definition: record.Evidence.Definition, Bindings: record.Bindings,
			Actor: "system", UpdatedAt: record.UpdatedAt, Inference: record.Evidence.Inference,
		}, nil
	}
	if e != nil {
		return d, e
	}
	if json.Unmarshal(b, &d) != nil || d.ID != id || d.Revision < 1 || d.Validate(tenant) != nil {
		return d, schemacatalog.ErrNotReady
	}
	return d, nil
}
func (r *Repository) SaveRelation(ctx context.Context, tenant string, expected int64, d schemacatalog.DeclaredRelation) (schemacatalog.DeclaredRelation, error) {
	if d.Validate(tenant) != nil {
		return d, schemacatalog.ErrSearch
	}
	d.Revision = expected + 1
	d.UpdatedAt = time.Now().UTC()
	e := r.saveMeaning(ctx, tenant, "relation", d.ID, expected, d, []string{d.Definition.Left.Collection, d.Definition.Right.Collection}, "", d.State == "revoked")
	return d, e
}

// Keep both endpoint seeks visible to PostgreSQL even for a fresh namespace
// whose row estimate is small. Policy/fence/override filters MUST precede each
// branch LIMIT; otherwise filtered rows can hide executable neighbors.
const executableRelationshipCandidates = `SELECT a.id,
 CASE WHEN $9::text[] IS NULL THEN 0 ELSE (
  SELECT COALESCE(sum(length(term)+1),0) FROM unnest($9::text[]) term
  WHERE position(term in a.relation_search_text) > 0
 ) END AS relevance,
 CASE WHEN $9::text[] IS NULL THEN 0
  WHEN a.state='system_verified' THEN 2
  WHEN a.inference_score IS NOT NULL
   THEN 1+LEAST(1,GREATEST(0,a.inference_score))
  ELSE 1 END AS strength
FROM json_schema.automatic_relationships a
WHERE a.scope=$1 AND a.namespace=$2 AND a.tenant=$3 AND a.state IN ('system_verified','system_inferred')
 AND (a.state<>'system_inferred' OR $7::text[] IS NULL OR a.policy_digest=ANY($7))
 AND (a.state<>'system_inferred' OR NOT EXISTS (
  SELECT 1 FROM json_schema.declaration_fences f
  WHERE f.scope=a.scope AND f.namespace=a.namespace AND f.tenant=a.tenant
   AND f.collections @> ARRAY[a.left_collection,a.right_collection]::text[]
 ))
 AND NOT EXISTS (
  SELECT 1 FROM json_schema.meaning m
  WHERE m.scope=a.scope AND m.namespace=a.namespace AND m.tenant=a.tenant
   AND m.kind='relation' AND m.id=a.id
 )
 AND ($9::text[] IS NULL OR EXISTS (
  SELECT 1 FROM unnest($9::text[]) term
  WHERE position(term in a.relation_search_text) > 0
 ))
 AND ($10::text[] IS NULL OR NOT (a.id=ANY($10)))
 AND a.id>$5 COLLATE "C"`

const executableRelationshipSearchSQL = `WITH neighbors AS MATERIALIZED (
 (` + executableRelationshipCandidates + `
 AND a.left_collection=$4
 AND ($8::text[] IS NULL OR a.right_collection=ANY($8))
 ORDER BY relevance DESC,strength DESC,a.id COLLATE "C" LIMIT $6)
 UNION
 (` + executableRelationshipCandidates + `
 AND a.right_collection=$4
 AND ($8::text[] IS NULL OR a.left_collection=ANY($8))
 ORDER BY relevance DESC,strength DESC,a.id COLLATE "C" LIMIT $6)
)
SELECT a.id,a.revision,a.input_revision,a.payload,a.updated_at
FROM neighbors n JOIN LATERAL (
 SELECT a.id,a.revision,a.input_revision,a.payload,a.updated_at,a.namespace,a.tenant
 FROM json_schema.automatic_relationships a
 WHERE a.scope=$1 AND a.id=n.id
 LIMIT 1
) a ON a.namespace=$2 AND a.tenant=$3
ORDER BY n.relevance DESC,n.strength DESC,a.id COLLATE "C" LIMIT $6`

func (r *Repository) SearchRelations(ctx context.Context, tenant string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	if len(in.PreferredPeers) == 0 && len(in.RelevantTerms) == 0 && len(in.ExcludedIDs) == 0 {
		return r.searchRelationsPage(ctx, tenant, in, nil, nil, nil)
	}
	if len(in.PreferredPeers) > 20 || len(in.ExcludedIDs) > 64 || in.AfterID != "" || (len(in.RelevantTerms) > 0 && (schemacatalog.NavigationSearch{Terms: in.RelevantTerms, Limit: 1}).Validate() != nil) {
		return schemacatalog.RelationPage{}, schemacatalog.ErrSearch
	}
	seen := map[string]bool{}
	for _, peer := range in.PreferredPeers {
		if peer == in.Collection || seen[peer] || (jsonprofile.Collection{TenantID: tenant, CollectionID: peer}).Validate() != nil {
			return schemacatalog.RelationPage{}, schemacatalog.ErrSearch
		}
		seen[peer] = true
	}
	excluded := map[string]bool{}
	for _, id := range in.ExcludedIDs {
		if excluded[id] || !schemacatalog.ValidMeaningID(id) {
			return schemacatalog.RelationPage{}, schemacatalog.ErrSearch
		}
		excluded[id] = true
	}
	terms := make([]string, len(in.RelevantTerms))
	for i, term := range in.RelevantTerms {
		terms[i] = strings.ToLower(strings.TrimSpace(term))
	}
	// Independently bounded exact-peer, literal-relevance and ordinary pages.
	// Relevance changes this bounded observation's order only: the ordinary page is always
	// unioned back so a weak lexical hint cannot erase alternative mappings.
	// ExcludedIDs, rather than NextID, provides safe continuation of this union.
	pages := []schemacatalog.RelationPage{}
	if len(in.PreferredPeers) > 0 {
		page, err := r.searchRelationsPage(ctx, tenant, in, in.PreferredPeers, nil, in.ExcludedIDs)
		if err != nil {
			return page, err
		}
		pages = append(pages, page)
	}
	if len(terms) > 0 {
		page, err := r.searchRelationsPage(ctx, tenant, in, nil, terms, in.ExcludedIDs)
		if err != nil {
			return page, err
		}
		pages = append(pages, page)
	}
	ordinary, err := r.searchRelationsPage(ctx, tenant, in, nil, nil, in.ExcludedIDs)
	if err != nil {
		return ordinary, err
	}
	pages = append(pages, ordinary)
	out := schemacatalog.RelationPage{Relations: []schemacatalog.DeclaredRelation{}, ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	more := false
	ids := map[string]bool{}
	for _, page := range pages {
		more = more || page.NextID != ""
		for _, edge := range page.Relations {
			if !ids[edge.ID] {
				out.Relations = append(out.Relations, edge)
				ids[edge.ID] = true
			}
		}
	}
	if len(out.Relations) > in.Limit {
		out.Relations = out.Relations[:in.Limit]
		more = true
	}
	if more && len(out.Relations) > 0 {
		out.NextID = out.Relations[len(out.Relations)-1].ID
	}
	return out, nil
}

func (r *Repository) searchRelationsPage(ctx context.Context, tenant string, in schemacatalog.RelationSearch, peers, terms, excluded []string) (schemacatalog.RelationPage, error) {
	out := schemacatalog.RelationPage{Relations: []schemacatalog.DeclaredRelation{}, ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: in.Collection}).Validate() != nil || in.Limit < 1 || in.Limit > 100 || (in.AfterID != "" && !schemacatalog.ValidMeaningID(in.AfterID)) || (in.State != "" && in.State != "draft" && in.State != "approved" && in.State != "revoked") {
		return out, schemacatalog.ErrSearch
	}
	policyDigests := in.InferredPolicyDigests
	if policyDigests == nil && in.InferredPolicyDigest != nil {
		policyDigests = []string{*in.InferredPolicyDigest}
	}
	if policyDigests != nil {
		if len(policyDigests) > 4 {
			return out, schemacatalog.ErrSearch
		}
		seen := map[string]bool{}
		for _, digest := range policyDigests {
			if seen[digest] {
				return out, schemacatalog.ErrSearch
			}
			seen[digest] = true
		}
	}
	rows, e := r.db.QueryContext(ctx, `SELECT document FROM json_schema.meaning WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND kind='relation' AND collections @> ARRAY[$4]::text[] AND ($8::text[] IS NULL OR collections && $8) AND ($9::text[] IS NULL OR EXISTS (SELECT 1 FROM unnest($9::text[]) term WHERE position(term in lower(document::text)) > 0)) AND ($10::text[] IS NULL OR NOT (id=ANY($10))) AND ($5='' OR document->>'state'=$5) AND id>$6 COLLATE "C" ORDER BY CASE WHEN $9::text[] IS NULL THEN 0 ELSE (SELECT COALESCE(sum(length(term)+1),0) FROM unnest($9::text[]) term WHERE position(term in lower(document::text)) > 0) END DESC,id LIMIT $7`, r.discoveryScope(tenant), r.namespace, tenant, in.Collection, in.State, in.AfterID, in.Limit+1, peers, terms, excluded)
	if e != nil {
		return out, e
	}
	explicit := map[string]bool{}
	for rows.Next() {
		var b []byte
		var d schemacatalog.DeclaredRelation
		if e = rows.Scan(&b); e != nil {
			rows.Close()
			return out, e
		}
		if json.Unmarshal(b, &d) != nil || d.Validate(tenant) != nil || d.Revision < 1 {
			rows.Close()
			return out, schemacatalog.ErrNotReady
		}
		explicit[d.ID] = true
		out.Relations = append(out.Relations, d)
	}
	if e = rows.Err(); e != nil {
		rows.Close()
		return out, e
	}
	if e = rows.Close(); e != nil {
		return out, e
	}
	if in.State == "" || in.State == "approved" {
		rows, e = r.db.QueryContext(ctx, executableRelationshipSearchSQL,
			r.discoveryScope(tenant), r.namespace, tenant, in.Collection, in.AfterID, in.Limit+1, policyDigests, peers, terms, excluded)
		if e != nil {
			return out, e
		}
		for rows.Next() {
			var id, input string
			var revision int64
			var raw []byte
			var updated time.Time
			if e = rows.Scan(&id, &revision, &input, &raw, &updated); e != nil {
				rows.Close()
				return out, e
			}
			if explicit[id] {
				continue
			}
			var record schemacatalog.AutomaticRelationshipRecord
			if json.Unmarshal(raw, &record) != nil {
				rows.Close()
				return out, schemacatalog.ErrNotReady
			}
			out.Relations = append(out.Relations, schemacatalog.DeclaredRelation{
				ID: id, Revision: revision, State: record.State,
				Definition: record.Evidence.Definition, Bindings: record.Bindings,
				Actor: "system", UpdatedAt: updated, Inference: record.Evidence.Inference,
			})
		}
		if e = rows.Err(); e != nil {
			rows.Close()
			return out, e
		}
		if e = rows.Close(); e != nil {
			return out, e
		}
	}
	sort.Slice(out.Relations, func(i, j int) bool {
		if len(terms) > 0 {
			a, b := relationLiteralRelevance(out.Relations[i], terms), relationLiteralRelevance(out.Relations[j], terms)
			if a != b {
				return a > b
			}
			aStrength, bStrength := relationRetrievalStrength(out.Relations[i]), relationRetrievalStrength(out.Relations[j])
			if aStrength != bStrength {
				return aStrength > bStrength
			}
		}
		return out.Relations[i].ID < out.Relations[j].ID
	})
	if len(out.Relations) > in.Limit {
		out.Relations = out.Relations[:in.Limit]
		out.NextID = out.Relations[len(out.Relations)-1].ID
	}
	return out, nil
}

func relationLiteralRelevance(relation schemacatalog.DeclaredRelation, terms []string) int {
	pairs, _ := json.Marshal(relation.Definition.Pairs)
	bindings, _ := json.Marshal(relation.Bindings)
	text := strings.ToLower(strings.Join([]string{
		relation.Definition.Left.Collection,
		relation.Definition.Right.Collection,
		relation.Definition.Description,
		string(pairs),
		string(bindings),
	}, " "))
	score := 0
	for _, term := range terms {
		if strings.Contains(text, term) {
			score += len(term) + 1
		}
	}
	return score
}

// Retrieval strength orders otherwise equally relevant metadata; it never
// authorizes a relationship. Caller-approved definitions remain the strongest
// source of meaning, strict system verification precedes statistical inference,
// and inferred relationships retain their host-policy association ordering.
func relationRetrievalStrength(relation schemacatalog.DeclaredRelation) float64 {
	switch relation.State {
	case "approved":
		return 3
	case schemacatalog.AutomaticVerifiedState:
		return 2
	case schemacatalog.AutomaticInferredState:
		if relation.Inference != nil && relation.Inference.Valid() {
			return 1 + relation.Inference.Score
		}
		return 1
	default:
		return 0
	}
}
