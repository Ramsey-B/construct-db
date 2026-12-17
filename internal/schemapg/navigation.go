package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

const navigationDDL = `
CREATE TABLE IF NOT EXISTS json_schema.navigation_documents (
 generation_id BIGINT NOT NULL REFERENCES json_schema.generations(id) ON DELETE CASCADE,
 document_id TEXT NOT NULL, kind TEXT NOT NULL,
 tenant TEXT NOT NULL, collection TEXT NOT NULL,
 field_id TEXT NOT NULL DEFAULT '', path TEXT COLLATE "C" NOT NULL DEFAULT '',
 text TEXT NOT NULL, search TEXT NOT NULL, digest TEXT NOT NULL,
 semantic BOOLEAN NOT NULL, document JSONB NOT NULL,
 PRIMARY KEY(generation_id,document_id),
 CHECK(kind IN ('collection','description','field','structural')),
 CHECK(octet_length(text)<=65536),
 CHECK(octet_length(digest)=64)
);
CREATE INDEX IF NOT EXISTS schema_navigation_search ON json_schema.navigation_documents USING gin(search gin_trgm_ops);
CREATE INDEX IF NOT EXISTS schema_navigation_collection ON json_schema.navigation_documents(tenant,collection,generation_id);
DO $$ BEGIN
 IF EXISTS (
  SELECT 1 FROM pg_constraint
  WHERE conname='navigation_documents_kind_check'
   AND conrelid='json_schema.navigation_documents'::regclass
   AND position('structural' in pg_get_constraintdef(oid))=0
 ) THEN
  ALTER TABLE json_schema.navigation_documents DROP CONSTRAINT navigation_documents_kind_check;
  ALTER TABLE json_schema.navigation_documents ADD CONSTRAINT navigation_documents_kind_check
   CHECK(kind IN ('collection','description','field','structural'));
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS json_schema.navigation_nodes (
 generation_id BIGINT NOT NULL REFERENCES json_schema.generations(id) ON DELETE CASCADE,
 path TEXT COLLATE "C" NOT NULL, parent TEXT COLLATE "C" NOT NULL,
 card JSONB NOT NULL,
 PRIMARY KEY(generation_id,path)
);
CREATE INDEX IF NOT EXISTS schema_navigation_children ON json_schema.navigation_nodes(generation_id,parent,path);
`

func replaceNavigation(ctx context.Context, tx *sql.Tx, generation int64, p jsonprofile.Summary) error {
	docs, cards, err := metanav.Build(p.Source.TenantID, p.Source.Collection.CollectionID, p.Fields, nil)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.navigation_documents WHERE generation_id=$1`, generation); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM json_schema.navigation_nodes WHERE generation_id=$1`, generation); err != nil {
		return err
	}
	return insertNavigation(ctx, tx, generation, docs, cards)
}

func upsertNavigation(ctx context.Context, tx *sql.Tx, generation int64, p jsonprofile.Summary) error {
	docs, cards, err := metanav.Build(p.Source.TenantID, p.Source.Collection.CollectionID, p.Fields, nil)
	if err != nil {
		return err
	}
	return insertNavigation(ctx, tx, generation, docs, cards)
}

func insertNavigation(ctx context.Context, tx *sql.Tx, generation int64, docs []metanav.Document, cards []metanav.FieldCard) error {
	rawDocs, err := json.Marshal(docs)
	if err != nil || len(rawDocs) > 32<<20 {
		return fmt.Errorf("navigation documents exceed publication budget")
	}
	rawCards, err := json.Marshal(cards)
	if err != nil || len(rawCards) > 32<<20 {
		return fmt.Errorf("navigation nodes exceed publication budget")
	}
	if len(docs) > 0 {
		_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.navigation_documents(generation_id,document_id,kind,tenant,collection,field_id,path,text,search,digest,semantic,document)
SELECT $1,d->>'id',d->>'kind',d->>'tenant',d->>'collection',COALESCE(d->>'field_id',''),
 COALESCE(f.field->>'path',''),d->>'text',lower(d->>'text'),d->>'digest',(d->>'semantic')::boolean,d
FROM jsonb_array_elements($2::jsonb) d
LEFT JOIN json_schema.fields f ON f.catalog_id=$1 AND f.field_id=COALESCE(d->>'field_id','')
ON CONFLICT(generation_id,document_id) DO UPDATE SET
 kind=excluded.kind,tenant=excluded.tenant,collection=excluded.collection,
 field_id=excluded.field_id,path=excluded.path,text=excluded.text,search=excluded.search,
 digest=excluded.digest,semantic=excluded.semantic,document=excluded.document`, generation, rawDocs)
		if err != nil {
			return err
		}
	}
	if len(cards) > 0 {
		_, err = tx.ExecContext(ctx, `INSERT INTO json_schema.navigation_nodes(generation_id,path,parent,card)
SELECT $1,c->>'path',COALESCE(c->>'parent',''),c FROM jsonb_array_elements($2::jsonb) c
ON CONFLICT(generation_id,path) DO UPDATE SET parent=excluded.parent,
card=CASE WHEN COALESCE(excluded.card->>'field_id','')<>'' THEN excluded.card ELSE navigation_nodes.card END`, generation, rawCards)
	}
	return err
}

type navigationQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (r *Repository) NavigationCandidates(ctx context.Context, tenant string, search schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
	return r.navigationCandidates(ctx, r.db, tenant, search)
}

func (r *Repository) NavigationCandidatesBatch(ctx context.Context, tenant string, searches []schemacatalog.NavigationSearch) ([]schemacatalog.NavigationPage, error) {
	if len(searches) == 0 || len(searches) > 9 {
		return nil, fmt.Errorf("invalid navigation batch")
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	pages := make([]schemacatalog.NavigationPage, 0, len(searches))
	for _, search := range searches {
		page, err := r.navigationCandidates(ctx, tx, tenant, search)
		if err != nil {
			return nil, err
		}
		pages = append(pages, page)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return pages, nil
}

func (r *Repository) navigationCandidates(ctx context.Context, queryer navigationQuerier, tenant string, search schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
	out := schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: string(metanav.SemanticUnavailable)}
	if err := search.Validate(); err != nil || (jsonprofile.Collection{TenantID: tenant, CollectionID: "catalog"}).Validate() != nil {
		return out, fmt.Errorf("invalid navigation search")
	}
	args := []any{r.namespace, tenant}
	values := make([]string, 0, len(search.Terms)*2)
	for _, original := range search.Terms {
		term := strings.ToLower(strings.TrimSpace(original))
		for _, match := range navigationLexicalVariants(term) {
			pattern := "%" + strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(match) + "%"
			args = append(args, term, match, pattern)
			values = append(values, fmt.Sprintf("($%d::text,$%d::text,$%d::text)", len(args)-2, len(args)-1, len(args)))
		}
	}
	args = append(args, search.Limit)
	// A term inside a long qualified path is useful retrieval evidence, but
	// should not tie its direct path solely because both contain the substring.
	// Normalize field-document contribution by token length. Keep exact names,
	// tags and caller prose precedence; max per term prevents duplicate parent
	// array paths from inflating evidence. This ranks candidates, never joins.
	query := `WITH q(term,match,pattern) AS (VALUES ` + strings.Join(values, ",") + `),
evidence AS (
 SELECT c.collection,c.revision,q.term,'tag'::text kind,''::text field_id,''::text path,20 weight
 FROM json_schema.collection_tags t JOIN q ON t.tags @> jsonb_build_array(q.match)
 JOIN json_schema.current c ON c.namespace=t.namespace AND c.tenant=t.tenant AND c.collection=t.collection
 WHERE t.namespace=$1 AND t.tenant=$2
 UNION ALL
 SELECT c.collection,c.revision,q.term,'collection'::text kind,''::text field_id,''::text path,
        CASE WHEN lower(c.collection)=q.match THEN 1000 ELSE 20 END weight
 FROM json_schema.current c JOIN q ON strpos(lower(c.collection),q.match)>0
 WHERE c.namespace=$1 AND c.tenant=$2
 UNION ALL
 SELECT c.collection,c.revision,q.term,d.kind,d.field_id,d.path,
        CASE d.kind WHEN 'collection' THEN 20 WHEN 'description' THEN 15
          ELSE 5.0 / sqrt(greatest(1,1+length(d.search)-length(replace(d.search,' ','')))) END weight
 FROM json_schema.current c
 JOIN json_schema.navigation_documents d ON d.generation_id=c.catalog_id
 JOIN q ON d.search LIKE q.pattern ESCAPE '\'
 WHERE c.namespace=$1 AND c.tenant=$2
 UNION ALL
 SELECT c.collection,c.revision,q.term,'description'::text,m.field,''::text,15
 FROM json_schema.current c
 JOIN json_schema.meaning m ON m.namespace=c.namespace AND m.tenant=c.tenant
      AND m.collections @> ARRAY[c.collection]::text[]
 JOIN q ON lower(m.document->>'text') LIKE q.pattern ESCAPE '\'
 WHERE c.namespace=$1 AND c.tenant=$2 AND m.kind='description' AND NOT m.deleted
),
per_term AS (
 SELECT collection,revision,term,max(weight) weight FROM evidence GROUP BY collection,revision,term
),
ranked AS (
 SELECT collection,revision,sum(weight)::double precision score
 FROM per_term GROUP BY collection,revision
 ORDER BY score DESC,collection COLLATE "C" LIMIT $` + fmt.Sprint(len(args)) + `
),
details AS (
 SELECT e.*,row_number() OVER (
   PARTITION BY e.collection ORDER BY e.weight DESC,e.kind,e.path COLLATE "C",e.term
 ) ordinal
 FROM evidence e JOIN ranked r USING(collection,revision)
)
SELECT r.collection,r.revision,r.score,d.kind,d.term,d.field_id,d.path
FROM ranked r JOIN details d USING(collection,revision)
WHERE d.ordinal<=4
ORDER BY r.score DESC,r.collection COLLATE "C",d.ordinal`
	rows, err := queryer.QueryContext(ctx, query, args...)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	positions := map[string]int{}
	for rows.Next() {
		var collection, kind, term, field, path string
		var generation int64
		var score float64
		if err = rows.Scan(&collection, &generation, &score, &kind, &term, &field, &path); err != nil {
			return out, err
		}
		position, exists := positions[collection]
		if !exists {
			position = len(out.Cards)
			positions[collection] = position
			out.Cards = append(out.Cards, schemacatalog.CollectionCard{Collection: collection, Generation: generation, Score: score})
		}
		out.Cards[position].Matches = append(out.Cards[position].Matches, schemacatalog.NavigationMatch{Kind: kind, Text: term, FieldID: field, Path: path})
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if r.semantic == nil {
		return out, nil
	}
	hits, coverage, err := r.semantic.SearchMetadata(ctx, tenant, strings.Join(search.Terms, " "), min(100, search.Limit*4))
	if err != nil {
		// Semantic retrieval is optional. Provider/index failure is explicit in
		// coverage but cannot remove exact/lexical availability.
		out.SemanticCoverage = string(metanav.SemanticUnavailable)
		return out, nil
	}
	out.SemanticCoverage = string(coverage)
	type fused struct {
		card  schemacatalog.CollectionCard
		score float64
	}
	combined := map[string]*fused{}
	for rank, card := range out.Cards {
		score := 1 / float64(61+rank)
		if card.Score >= 1000 {
			score += 10
		}
		combined[card.Collection] = &fused{card: card, score: score}
	}
	for rank, hit := range hits {
		entry := combined[hit.Document.Collection]
		if entry == nil {
			var generation int64
			err = queryer.QueryRowContext(ctx, `SELECT revision FROM json_schema.current
WHERE namespace=$1 AND tenant=$2 AND collection=$3`,
				r.namespace, tenant, hit.Document.Collection).Scan(&generation)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return out, err
			}
			entry = &fused{card: schemacatalog.CollectionCard{
				Collection: hit.Document.Collection, Generation: generation,
			}}
			combined[hit.Document.Collection] = entry
		}
		entry.score += 1 / float64(61+rank)
		entry.card.Matches = append(entry.card.Matches, schemacatalog.NavigationMatch{
			Kind: "semantic", Text: strings.Join(search.Terms, " "),
			FieldID: hit.Document.FieldID, FieldIDs: append([]string(nil), hit.Document.FieldIDs...),
		})
	}
	out.Cards = out.Cards[:0]
	for _, entry := range combined {
		entry.card.Score = entry.score
		out.Cards = append(out.Cards, entry.card)
	}
	sort.Slice(out.Cards, func(i, j int) bool {
		if out.Cards[i].Score != out.Cards[j].Score {
			return out.Cards[i].Score > out.Cards[j].Score
		}
		return out.Cards[i].Collection < out.Cards[j].Collection
	})
	if len(out.Cards) > search.Limit {
		out.Cards = out.Cards[:search.Limit]
	}
	return out, nil
}

// navigationLexicalVariants handles only deterministic English inflections where
// literal substring lookup loses the shared stem (identity/identities,
// policy/policies). It broadens candidate nomination, never scope selection,
// relationship authority or predicate meaning. All variants retain one logical
// term in per_term so an inflection cannot inflate a collection's score.
func navigationLexicalVariants(term string) []string {
	out := []string{term}
	if strings.ContainsRune(term, '_') {
		// JSON field names are retained literally in caller prose while indexed
		// field documents tokenize separators for natural-language retrieval.
		// Treat those forms as one logical term so a compound path cannot lose its
		// exact peer to generic component matches; per_term still contributes once.
		out = append(out, strings.Join(strings.FieldsFunc(term, func(r rune) bool { return r == '_' }), " "))
	}
	if len(term) > 4 && strings.HasSuffix(term, "ies") {
		out = append(out, strings.TrimSuffix(term, "ies")+"y")
		return out
	}
	if len(term) > 3 && strings.HasSuffix(term, "y") {
		before := term[len(term)-2]
		if !strings.ContainsRune("aeiou", rune(before)) {
			out = append(out, strings.TrimSuffix(term, "y")+"ies")
		}
	}
	return out
}

func (r *Repository) Children(ctx context.Context, collection jsonprofile.Collection, search schemacatalog.ChildSearch) (schemacatalog.ChildPage, error) {
	var out schemacatalog.ChildPage
	if err := search.Validate(); err != nil {
		return out, err
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	header, generation, err := r.readHeader(ctx, tx, collection)
	if err != nil {
		return out, err
	}
	if header.Revision != search.Revision {
		return out, schemacatalog.ErrConflict
	}
	rows, err := tx.QueryContext(ctx, `SELECT n.card,
 (SELECT count(*) FROM json_schema.navigation_nodes child WHERE child.generation_id=n.generation_id AND child.parent=n.path)
FROM json_schema.navigation_nodes n
WHERE n.generation_id=$1 AND n.parent=$2 AND n.path>$3 COLLATE "C"
ORDER BY n.path LIMIT $4`, generation, search.Parent, search.AfterPath, search.Limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var children int
		if err = rows.Scan(&raw, &children); err != nil {
			return out, err
		}
		var card metanav.FieldCard
		if json.Unmarshal(raw, &card) != nil {
			return out, schemacatalog.ErrNotReady
		}
		if len(out.Nodes) == search.Limit {
			out.NextPath = out.Nodes[len(out.Nodes)-1].Path
			break
		}
		out.Nodes = append(out.Nodes, schemacatalog.FieldNode{
			FieldID: card.FieldID, Path: card.Path, Parent: card.Parent,
			Label: card.Label, Depth: card.Depth, ChildCount: children,
			Array: card.Array, Leaf: card.Leaf, Nullable: card.Nullable,
			Repeated: card.Repeated, Cardinality: card.Cardinality, Types: card.Types,
			Formats: card.Formats, ArrayAncestors: card.ArrayAncestors,
		})
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	out.Header = header
	return out, nil
}

var _ schemacatalog.NavigationReader = (*Repository)(nil)
var _ schemacatalog.NavigationBatchReader = (*Repository)(nil)
var _ schemacatalog.FieldTreeReader = (*Repository)(nil)
