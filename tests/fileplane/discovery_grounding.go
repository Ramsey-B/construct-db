package fileplane

import (
	"context"
	"database/sql"
	"sort"
	"time"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

const discoveryComponentLimit = 32

// At most 32 exact indexed existence seeks, including common terms. LIMIT is
// inside the correlated lateral query so a ubiquitous term is never enumerated
// or counted. No vocabulary scan, schema scan, fuzzy search or data read.
const discoveryGroundingSQL = `SELECT q.term FROM unnest($3::text[]) q(term)
CROSS JOIN LATERAL (SELECT 1 FROM qualification.file_catalog_terms
 WHERE namespace=$1 AND tenant_key=$2 AND term=q.term LIMIT 1) hit ORDER BY q.term`

type discoveryTermEvidence struct {
	Terms       []string `json:"indexed_terms"`
	Checks      int      `json:"checks"`
	PostingRows int      `json:"posting_rows"`
}

func discoveryHintTerms(hints []string) ([][]string, []string, error) {
	if len(hints) == 0 || len(hints) > 8 {
		return nil, nil, ErrCatalogPage
	}
	var groups [][]string
	seen := map[string]bool{}
	for _, hint := range hints {
		if hint == "" || len(hint) > 64 || !utf8.ValidString(hint) {
			return nil, nil, ErrCatalogPage
		}
		parts := catalogTokens(hint, false)
		if len(parts) == 0 || len(parts) > 8 {
			return nil, nil, ErrCatalogPage
		}
		groups = append(groups, parts)
		for _, term := range parts {
			seen[term] = true
		}
		if len(seen) > discoveryComponentLimit {
			return nil, nil, ErrCatalogPage
		}
	}
	terms := make([]string, 0, len(seen))
	for term := range seen {
		terms = append(terms, term)
	}
	sort.Strings(terms)
	return groups, terms, nil
}

// Internal whole-tenant-authorized boundary, like SearchPublishedCatalog. A
// version mismatch refuses rather than combining hints from different catalogs.
// Presence is relative to the published structural index only. It is not a
// field alias, execution permission, complete catalog, or data-zero answer.
func (p *Plane) groundDiscoveryHints(ctx context.Context, ns, tenant, view string, hints []string) (*discoveryTermEvidence, error) {
	if !namespacePattern.MatchString(ns) || view == "" || !validCatalogCursor(view) || (jsonprofile.Collection{TenantID: tenant, CollectionID: "validation"}).Validate() != nil {
		return nil, ErrCatalogPage
	}
	_, terms, err := discoveryHintTerms(hints)
	if err != nil {
		return nil, err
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
	actual, err := publishedCatalogView(ctx, tx, ns, tenant)
	if err != nil {
		return nil, err
	}
	if actual != view {
		return nil, ErrCatalogView
	}
	rows, err := tx.QueryContext(ctx, discoveryGroundingSQL, ns, catalogHash(tenant), terms)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &discoveryTermEvidence{Terms: []string{}, Checks: len(terms)}
	for rows.Next() {
		var term string
		if err = rows.Scan(&term); err != nil {
			return nil, err
		}
		out.Terms = append(out.Terms, term)
		out.PostingRows++
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}
