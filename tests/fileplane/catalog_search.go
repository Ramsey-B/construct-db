package fileplane

// Structural discovery only: lexical hits are candidates, never join evidence
// or proof that a natural-language question has been understood.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

const catalogSearchSQL = `
ALTER TABLE qualification.file_catalog_nodes ADD COLUMN IF NOT EXISTS search_state TEXT NOT NULL DEFAULT 'pending';
CREATE INDEX IF NOT EXISTS file_catalog_search_gaps ON qualification.file_catalog_nodes(namespace,tenant_key,collection_key)
 WHERE prefix='' AND search_state<>'ready';
CREATE INDEX IF NOT EXISTS file_catalog_search_backfill ON qualification.file_catalog_nodes(namespace,collection_key)
 WHERE prefix='' AND status='ready' AND search_state='pending';
CREATE TABLE IF NOT EXISTS qualification.file_catalog_terms (
 namespace TEXT NOT NULL, tenant_key TEXT NOT NULL, term TEXT NOT NULL CHECK(octet_length(term)<=64), collection_key TEXT NOT NULL,
 PRIMARY KEY(namespace,tenant_key,term,collection_key),
 FOREIGN KEY(namespace,collection_key) REFERENCES qualification.file_catalog_collections
);
-- An owner expression supports bounded replacement, without also offering the
-- planner a collection-ordered scan that filters tenant/term after LIMIT startup.
CREATE INDEX IF NOT EXISTS file_catalog_terms_owner ON qualification.file_catalog_terms((namespace||':'||collection_key));
DROP INDEX IF EXISTS qualification.file_catalog_terms_collection;
`

const catalogSearchTerms = 256
const catalogSearchProbe = 64

var ErrCatalogSearchIncomplete = errors.New("catalog search coverage pending, refused, or unenrolled")
var ErrCatalogSearchBroad = errors.New("catalog search too broad; refine structural terms")

// Tokens deliberately exclude raw values, collection IDs and inferred synonyms.
// Keep both full camelCase words and their components. No stemming or substring
// semantics: lexical completeness is only relative to this versioned tokenizer.
func catalogSearchTokens(s string) []string {
	return catalogTokens(s, true)
}

// Both index and hint normalization share word/camel-case boundaries. The index
// also retains whole words; hint components must not retain a second, redundant
// requirement such as "orderline" when processing "orderLine.sku".
func catalogTokens(s string, wholeWords bool) []string {
	seen := map[string]bool{}
	for _, word := range strings.FieldsFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if wholeWords {
			seen[strings.ToLower(word)] = true
		}
		r := []rune(word)
		start := 0
		for i := 1; i < len(r); i++ {
			if unicode.IsUpper(r[i]) && (unicode.IsLower(r[i-1]) || (i+1 < len(r) && unicode.IsLower(r[i+1]))) {
				seen[strings.ToLower(string(r[start:i]))] = true
				start = i
			}
		}
		seen[strings.ToLower(string(r[start:]))] = true
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func catalogStructuralTerms(summary jsonprofile.Summary) ([]string, bool) {
	if !summary.Complete || summary.Version != jsonprofile.Version || len(summary.Fields) > 64 {
		return nil, false
	}
	seen := map[string]bool{}
	for _, f := range summary.Fields {
		// Decode quoted path components before tokenization (escaped quotes,
		// Unicode and literal punctuation are keys, not path syntax).
		path := f.Path
		if len(path) > 4096 || !strings.HasPrefix(path, "$") {
			return nil, false
		}
		for i := 1; i < len(path); {
			if strings.HasPrefix(path[i:], "[]") {
				i += 2
				continue
			}
			if !strings.HasPrefix(path[i:], `["`) {
				return nil, false
			}
			start := i + 1
			i += 2
			for i < len(path) && path[i] != '"' {
				if path[i] == '\\' {
					i++
				}
				i++
			}
			if i+1 >= len(path) || path[i+1] != ']' {
				return nil, false
			}
			var key string
			if json.Unmarshal([]byte(path[start:i+1]), &key) != nil {
				return nil, false
			}
			for _, term := range catalogSearchTokens(key) {
				if len(term) > 64 {
					return nil, false
				}
				seen[term] = true
				if len(seen) > catalogSearchTerms {
					return nil, false
				}
			}
			i += 2
		}
	}
	out := make([]string, 0, len(seen))
	for term := range seen {
		out = append(out, term)
	}
	sort.Strings(out)
	return out, true
}

// Runs in the same fenced publication transaction as the root summary. A failed
// term budget refuses discovery only; it must not break raw ingestion/profiling.
func publishCatalogTerms(ctx context.Context, tx *sql.Tx, a *catalogAttempt) error {
	if a.Prefix != "" {
		return nil
	}
	state := "refused"
	var terms []string
	if a.Status == "ready" && a.Evidence != nil {
		var ok bool
		terms, ok = catalogStructuralTerms(a.Evidence.Summary())
		if ok {
			state = "ready"
		}
	}
	if err := replaceCatalogTerms(ctx, tx, a.Namespace, a.Key, a.Scope.TenantID, state, terms); err != nil {
		return err
	}
	if state == "ready" {
		return publishCatalogCard(ctx, tx, a.Namespace, a.Key, a.Scope.TenantID, a.Evidence.Summary())
	}
	return nil
}

func replaceCatalogTerms(ctx context.Context, tx *sql.Tx, ns, key, tenant, state string, terms []string) error {
	if state != "ready" {
		// Leave last-good postings available to published discovery. Strict/live
		// search still refuses through search_state and the tenant coverage check.
		_, err := tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state=$3 WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, key, state)
		return err
	}
	if terms == nil {
		terms = []string{}
	}
	// Profiles may change on every replacement while the schema stays the same.
	// Preserve unchanged posting tuples instead of rewriting the entire index.
	if _, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_catalog_terms WHERE namespace||':'||collection_key=$1||':'||$2 AND namespace=$1 AND collection_key=$2 AND NOT(term=ANY($3::text[]))`, ns, key, terms); err != nil {
		return err
	}
	if state == "ready" && len(terms) > 0 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_terms SELECT $1,$2,term,$3 FROM unnest($4::text[]) t(term) ON CONFLICT DO NOTHING`, ns, catalogHash(tenant), key, terms); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state=$3 WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, key, state)
	return err
}

// One existing ready root per worker step. No full-catalog startup backfill or
// manual trigger. Refused/oversized roots leave the queue until new evidence is
// published. The row CAS fences generation and delete/recreate incarnation.
func (p *Plane) catalogSearchBackfill(ctx context.Context, ns string, prepared func()) (bool, error) {
	var key, tenant, collection, incarnation string
	var generation int64
	var raw []byte
	err := p.DB.QueryRowContext(ctx, `SELECT n.collection_key,c.tenant,c.collection,n.generation,n.incarnation::text,CASE WHEN octet_length(n.summary::text)<=1048576 THEN n.summary ELSE NULL END FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) WHERE n.namespace=$1 AND n.prefix='' AND n.status='ready' AND (n.search_state='pending' OR NOT n.published_ready) ORDER BY n.collection_key LIMIT 1`, ns).Scan(&key, &tenant, &collection, &generation, &incarnation, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	state := "refused"
	var summary jsonprofile.Summary
	var terms []string
	if json.Unmarshal(raw, &summary) == nil && summary.Source.Collection == (jsonprofile.Collection{TenantID: tenant, CollectionID: collection}) {
		var ok bool
		terms, ok = catalogStructuralTerms(summary)
		if ok {
			state = "ready"
		}
	}
	if prepared != nil {
		prepared()
	} // qualification fault injection, not caller input
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// Match publication/admission lock order. Backfill can publish a new catalog
	// version and must not race past a discovery guard held by query pinning.
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return false, err
	}
	r, err := tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state=$5,published_ready=true WHERE namespace=$1 AND collection_key=$2 AND prefix='' AND generation=$3 AND incarnation=$4::uuid AND status='ready' AND (search_state='pending' OR NOT published_ready)`, ns, key, generation, incarnation, state)
	if err != nil {
		return false, err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return true, nil
	}
	if err = replaceCatalogTerms(ctx, tx, ns, key, tenant, state, terms); err != nil {
		return false, err
	}
	if state == "ready" {
		if err = publishCatalogCard(ctx, tx, ns, key, tenant, summary); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

type CatalogSearchRequest struct {
	Tenant         string
	Terms          []string // 1..8 normalized structural terms, AND within a collection
	PublishedView  string   // optional optimistic continuation, published search only
	RequiredFields []string // optional 1..4 exact leaf names (case-insensitive), published only
}
type CatalogSearchWork struct {
	Probes              int `json:"probes"`
	PostingRows         int `json:"posting_rows"`
	MembershipChecks    int `json:"membership_checks"`
	CardsRead           int `json:"cards_read"`
	SchemasExamined     int `json:"schemas_examined,omitempty"`
	SchemaBytes         int `json:"schema_bytes,omitempty"`
	IntersectionQueries int `json:"intersection_queries,omitempty"`
	IntersectionRows    int `json:"intersection_rows,omitempty"` // returned keys, NOT internal GIN work
}
type CatalogSearchResult struct {
	AbsentTerm           string                 `json:"absent_term,omitempty"` // absent from this index view, not proof about raw records
	PublishedView        string                 `json:"published_view,omitempty"`
	LiveCoverageComplete bool                   `json:"live_coverage_complete"`
	Version              string                 `json:"version"`
	View                 string                 `json:"view"`
	Candidates           []CatalogDiscoveryCard `json:"candidates"`
	LexicalComplete      bool                   `json:"lexical_complete"`
	NeedsSelection       bool                   `json:"needs_selection"`
	Work                 CatalogSearchWork      `json:"work"`
}
type CatalogDiscoveryCard struct {
	CollectionKey string `json:"collection_key"`
	Collection    string `json:"collection"`
	Generation    int64  `json:"generation"`
	Incarnation   string `json:"incarnation"`
}

const catalogTermProbeSQL = `SELECT collection_key FROM qualification.file_catalog_terms WHERE namespace=$1 AND tenant_key=$2 AND term=$3 ORDER BY collection_key LIMIT 65`
const catalogTermMembershipSQL = `SELECT p.collection_key FROM unnest($4::text[]) c(key) CROSS JOIN LATERAL
 (SELECT collection_key FROM qualification.file_catalog_terms WHERE namespace=$1 AND tenant_key=$2 AND term=$3 AND collection_key=c.key LIMIT 1) p ORDER BY p.collection_key`
const catalogSearchGapsSQL = `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2) OR EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND tenant_key=$2 AND prefix='' AND search_state<>'ready')`
const catalogSearchCardsSQL = `SELECT c.collection_key,c.tenant,c.collection,n.generation,n.incarnation::text,n.status,n.search_state FROM qualification.file_catalog_collections c JOIN qualification.file_catalog_nodes n USING(namespace,collection_key) WHERE c.namespace=$1 AND c.collection_key=ANY($2::text[]) AND n.prefix='' ORDER BY c.collection_key`

// SearchCatalogCollections is an INTERNAL whole-tenant-authorized discovery
// boundary. Tenant comes from the trusted caller, never from an LLM. This is not
// suitable for a principal restricted to only some collections. It reads no root
// summaries or raw records, and never enumerates the collection registry.
func (p *Plane) SearchCatalogCollections(ctx context.Context, ns string, in CatalogSearchRequest) (*CatalogSearchResult, error) {
	if in.PublishedView != "" {
		return nil, ErrCatalogPage
	}
	return p.searchCatalogCollections(ctx, ns, in, false)
}

func (p *Plane) searchCatalogCollections(ctx context.Context, ns string, in CatalogSearchRequest, published bool) (*CatalogSearchResult, error) {
	if !namespacePattern.MatchString(ns) || len(in.Terms) < 1 || len(in.Terms) > 8 || !validCatalogCursor(in.PublishedView) {
		return nil, ErrCatalogPage
	}
	if err := (jsonprofile.Collection{TenantID: in.Tenant, CollectionID: "validation"}).Validate(); err != nil {
		return nil, err
	}
	if len(in.RequiredFields) > 0 {
		if !published {
			return nil, ErrCatalogPage
		}
		if _, err := requiredFieldTerms(in.RequiredFields); err != nil {
			return nil, err
		}
	}
	terms := append([]string(nil), in.Terms...)
	for _, term := range terms {
		if term == "" || len(term) > 64 || !utf8.ValidString(term) {
			return nil, ErrCatalogPage
		}
		for _, r := range term {
			if !unicode.IsLower(r) && !unicode.IsDigit(r) && !unicode.IsLetter(r) {
				return nil, ErrCatalogPage
			}
		}
		if strings.ToLower(term) != term {
			return nil, ErrCatalogPage
		}
	}
	sort.Strings(terms)
	for i := 1; i < len(terms); i++ {
		if terms[i] == terms[i-1] {
			return nil, ErrCatalogPage
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT set_config('statement_timeout','2000',true)`); err != nil {
		return nil, err
	}
	yes, err := catalogEnrolled(ctx, tx, ns)
	if err != nil {
		return nil, err
	}
	if !yes {
		return nil, ErrCatalogSearchIncomplete
	}
	tenant := catalogHash(in.Tenant)
	var gap bool
	gapSQL := catalogSearchGapsSQL
	if published {
		gapSQL = catalogPublishedGapsSQL
	}
	if err = tx.QueryRowContext(ctx, gapSQL, ns, tenant).Scan(&gap); err != nil {
		return nil, err
	}
	if gap && !published {
		return nil, ErrCatalogSearchIncomplete
	}
	out := &CatalogSearchResult{Version: "structural-discovery-v1", Candidates: []CatalogDiscoveryCard{}}
	out.LiveCoverageComplete = !gap
	if published {
		out.Version = "published-discovery-v1"
		out.PublishedView, err = publishedCatalogView(ctx, tx, ns, in.Tenant)
		if err != nil {
			return nil, err
		}
		if in.PublishedView != "" && in.PublishedView != out.PublishedView {
			return nil, ErrCatalogView
		}
	}
	// Any exhausted posting list is a complete anchor for an AND search. Probe
	// caps avoid counting/scanning a ubiquitous term. Never intersect truncated
	// lists: a rare valid match may sort beyond every truncated prefix.
	var keys []string
	anchor := ""
	for _, term := range terms {
		rows, e := tx.QueryContext(ctx, catalogTermProbeSQL, ns, tenant, term)
		if e != nil {
			return nil, e
		}
		out.Work.Probes++
		var found []string
		for rows.Next() {
			var key string
			if e = rows.Scan(&key); e != nil {
				break
			}
			found = append(found, key)
		}
		if e == nil {
			e = rows.Err()
		}
		rows.Close()
		if e != nil {
			return nil, e
		}
		out.Work.PostingRows += len(found)
		if len(found) <= catalogSearchProbe {
			if len(found) == 0 {
				out.AbsentTerm = term
			}
			keys, anchor = found, term
			break
		}
	}
	if anchor == "" {
		if !published || len(in.RequiredFields) == 0 {
			return nil, ErrCatalogSearchBroad
		}
		keys, err = searchCatalogConjunction(ctx, tx, ns, in.Tenant, terms, in.RequiredFields, &out.Work)
		if err != nil {
			return nil, err
		}
		// Native intersection already checked every lexical term. The same
		// snapshot's full schemas are still verified below before returning cards.
		anchor = "native-intersection"
	}
	for _, term := range terms {
		if anchor == "native-intersection" || term == anchor || len(keys) == 0 {
			continue
		}
		out.Work.MembershipChecks += len(keys)
		rows, e := tx.QueryContext(ctx, catalogTermMembershipSQL, ns, tenant, term, keys)
		if e != nil {
			return nil, e
		}
		var found []string
		for rows.Next() {
			var key string
			if e = rows.Scan(&key); e != nil {
				break
			}
			found = append(found, key)
		}
		if e == nil {
			e = rows.Err()
		}
		rows.Close()
		if e != nil {
			return nil, e
		}
		keys = found
	}
	if len(keys) > 0 && len(in.RequiredFields) > 0 {
		keys, err = filterRequiredCatalogFields(ctx, tx, ns, in.Tenant, keys, in.RequiredFields, &out.Work)
		if err != nil {
			return nil, err
		}
	}
	if len(keys) > 16 {
		return nil, ErrCatalogSearchBroad
	}
	if len(keys) > 0 {
		cardSQL := catalogSearchCardsSQL
		if published {
			cardSQL = `SELECT collection_key,tenant,collection,generation,incarnation::text,'ready','ready' FROM qualification.file_catalog_published WHERE namespace=$1 AND collection_key=ANY($2::text[]) ORDER BY collection_key`
		}
		rows, e := tx.QueryContext(ctx, cardSQL, ns, keys)
		if e != nil {
			return nil, e
		}
		for rows.Next() {
			var card CatalogDiscoveryCard
			var fullTenant, status, searchState string
			if e = rows.Scan(&card.CollectionKey, &fullTenant, &card.Collection, &card.Generation, &card.Incarnation, &status, &searchState); e != nil {
				break
			}
			if fullTenant != in.Tenant || status != "ready" || searchState != "ready" {
				e = ErrCatalogSearchIncomplete
				break
			}
			out.Candidates = append(out.Candidates, card)
		}
		if e == nil {
			e = rows.Err()
		}
		rows.Close()
		if e != nil {
			return nil, e
		}
		if len(out.Candidates) != len(keys) {
			return nil, ErrCatalogSearchIncomplete
		}
	}
	out.Work.CardsRead = len(out.Candidates)
	out.LexicalComplete = true
	out.NeedsSelection = len(out.Candidates) > 1
	encoded, err := json.Marshal(struct {
		Terms          []string
		RequiredFields []string `json:"RequiredFields,omitempty"`
		Candidates     []CatalogDiscoveryCard
	}{terms, in.RequiredFields, out.Candidates})
	if err != nil {
		return nil, err
	}
	out.View = catalogHash(out.Version, ns, in.Tenant, string(encoded))
	encoded, err = json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(encoded) > CatalogPageBytes {
		return nil, ErrCatalogPage
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}
