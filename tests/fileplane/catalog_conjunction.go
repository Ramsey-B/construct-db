package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Scoped keys prevent another tenant's common words from sharing posting lists.
// O(fields + lexical terms) storage, never all pairs/subsets of fields.
func conjunctionKeys(ns, tenant string, terms, leaves []string) []string {
	seen := map[string]bool{}
	for _, term := range terms {
		seen[catalogHash("conjunction-v1", ns, tenant, "term", term)] = true
	}
	for _, leaf := range leaves {
		seen[catalogHash("conjunction-v1", ns, tenant, "leaf", strings.ToLower(leaf))] = true
	}
	out := make([]string, 0, len(seen))
	for key := range seen {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func catalogConjunctionKeys(ns, tenant string, s jsonprofile.Summary) ([]string, error) {
	terms, ok := catalogStructuralTerms(s)
	if !ok || s.Source.TenantID != tenant {
		return nil, ErrCatalogSearchIncomplete
	}
	var leaves []string
	for _, field := range s.Fields {
		// Root/unnamed array elements have no leaf key. Structural parsing above
		// has already rejected malformed paths.
		if name, ok := catalogLeafName(field.Path); ok {
			leaves = append(leaves, name)
		}
	}
	return conjunctionKeys(ns, tenant, terms, leaves), nil
}

// LIMIT bounds returned candidates, not index work. GIN performs the exact
// conjunction; statement/context timeouts remain the DB-work admission bound.
// No ORDER BY: don't sort an arbitrarily large matching set before detecting overflow.
const catalogConjunctionSQL = `SELECT collection_key FROM qualification.file_catalog_published
 WHERE namespace||':'||tenant_key=$1||':'||$2 AND conjunction_keys @> $3::text[] LIMIT 17`

func searchCatalogConjunction(ctx context.Context, tx *sql.Tx, ns, tenant string, terms, leaves []string, work *CatalogSearchWork) ([]string, error) {
	var pending bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_published WHERE namespace=$1 AND tenant_key=$2 AND conjunction_keys IS NULL)`, ns, catalogHash(tenant)).Scan(&pending); err != nil {
		return nil, err
	}
	if pending {
		return nil, ErrCatalogSearchIncomplete
	}
	// A nonzero fuzzy limit is approximate: never allow it to label a prefix
	// complete. Settings are transaction-local, including on timeout/rollback.
	// This fallback specifically needs native bitmap intersection. A LIMIT can
	// mislead the optimizer into scanning the namespace/table for an expected
	// early match. The scope expression avoids an unrelated ordered B-tree
	// scan, and the transaction-local preference discourages a sequential scan.
	// Neither is a hard work guarantee: deadlines and measured plans still matter.
	if _, err := tx.ExecContext(ctx, `SELECT set_config('gin_fuzzy_search_limit','0',true),set_config('work_mem','4MB',true),set_config('enable_seqscan','off',true)`); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, catalogConjunctionSQL, ns, catalogHash(tenant), conjunctionKeys(ns, tenant, terms, leaves))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	work.IntersectionQueries++
	var keys []string
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
		work.IntersectionRows++
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(keys) > 16 {
		return nil, ErrCatalogSearchBroad
	}
	sort.Strings(keys)
	return keys, nil
}

// Existing automatic catalog worker backfills one last-good card at a time.
// NULL is a coverage gap, never an empty set. Row lock serializes with publish;
// only derived metadata changes, so no new schema revision is necessary.
func (p *Plane) catalogConjunctionBackfill(ctx context.Context, ns string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT set_config('statement_timeout','2000',true)`); err != nil {
		return false, err
	}
	var key, tenant string
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT collection_key,tenant,summary FROM qualification.file_catalog_published WHERE namespace=$1 AND conjunction_keys IS NULL ORDER BY tenant_key,collection_key LIMIT 1 FOR UPDATE SKIP LOCKED`, ns).Scan(&key, &tenant, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var s jsonprofile.Summary
	if len(raw) > 1<<20 || json.Unmarshal(raw, &s) != nil || catalogHash(tenant, s.Source.CollectionID) != key {
		return false, ErrCatalogSearchIncomplete
	}
	keys, err := catalogConjunctionKeys(ns, tenant, s)
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_catalog_published SET conjunction_keys=$3 WHERE namespace=$1 AND collection_key=$2`, ns, key, keys); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
