package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const catalogPublishedSQL = `
ALTER TABLE qualification.file_catalog_nodes ADD COLUMN IF NOT EXISTS published_ready BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS file_catalog_published_backfill ON qualification.file_catalog_nodes(namespace,collection_key)
 WHERE prefix='' AND status='ready' AND (search_state='pending' OR NOT published_ready);
CREATE INDEX IF NOT EXISTS file_catalog_published_gaps ON qualification.file_catalog_nodes(namespace,tenant_key,collection_key)
 WHERE prefix='' AND (search_state<>'ready' OR NOT published_ready);
CREATE TABLE IF NOT EXISTS qualification.file_catalog_heads (
 namespace TEXT NOT NULL, tenant_key TEXT NOT NULL, tenant TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), incarnation UUID NOT NULL DEFAULT gen_random_uuid(),
 PRIMARY KEY(namespace,tenant_key)
);
CREATE TABLE IF NOT EXISTS qualification.file_catalog_published (
 namespace TEXT NOT NULL, collection_key TEXT NOT NULL, tenant_key TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 generation BIGINT NOT NULL, incarnation UUID NOT NULL, structural_hash TEXT NOT NULL,
 summary JSONB NOT NULL CHECK(octet_length(summary::text)<=1048576), published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,collection_key),
 FOREIGN KEY(namespace,collection_key) REFERENCES qualification.file_catalog_collections
);
ALTER TABLE qualification.file_catalog_published ADD COLUMN IF NOT EXISTS conjunction_keys TEXT[];
CREATE INDEX IF NOT EXISTS file_catalog_conjunction_gin ON qualification.file_catalog_published USING gin(conjunction_keys) WITH (fastupdate=off);
CREATE INDEX IF NOT EXISTS file_catalog_conjunction_pending ON qualification.file_catalog_published(namespace,tenant_key,collection_key) WHERE conjunction_keys IS NULL;
`

const catalogPublishedGapsSQL = `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2) OR EXISTS(SELECT 1 FROM qualification.file_catalog_nodes WHERE namespace=$1 AND tenant_key=$2 AND prefix='' AND (search_state<>'ready' OR NOT published_ready))`

// Fingerprint the query-relevant structure, not observed counts/distinct values
// or the source snapshot. Value-only ingestion must not churn discovery versions.
func catalogStructure(s jsonprofile.Summary) string {
	type field struct {
		ID, Path               string
		Arrays, Types, Formats []string
	}
	fields := make([]field, 0, len(s.Fields))
	for _, f := range s.Fields {
		x := field{ID: f.ID, Path: f.Path, Arrays: append([]string(nil), f.ArrayAncestors...)}
		for kind, n := range f.Types {
			if n > 0 {
				x.Types = append(x.Types, kind)
			}
		}
		for kind, n := range f.Formats {
			if n > 0 {
				x.Formats = append(x.Formats, kind)
			}
		}
		sort.Strings(x.Types)
		sort.Strings(x.Formats)
		fields = append(fields, x)
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].ID < fields[j].ID })
	b, _ := json.Marshal(fields)
	return catalogHash("published-structure-v1", string(b))
}

// Called only after the root generation/incarnation CAS, in that same tx.
// Keep one last-good card per collection, not one copy per record/revision.
func publishCatalogCard(ctx context.Context, tx *sql.Tx, ns, key, tenant string, s jsonprofile.Summary) error {
	keys, err := catalogConjunctionKeys(ns, tenant, s)
	if err != nil {
		return err
	}
	b, err := json.Marshal(s)
	if err != nil || len(b) > 1<<20 {
		return ErrCatalogPage
	}
	r, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_published AS old(namespace,collection_key,tenant_key,tenant,collection,generation,incarnation,structural_hash,summary,conjunction_keys)
 SELECT n.namespace,n.collection_key,n.tenant_key,c.tenant,c.collection,n.generation,n.incarnation,$3,$4,$5
 FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key)
 WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix=''
 ON CONFLICT(namespace,collection_key) DO UPDATE SET generation=EXCLUDED.generation,incarnation=EXCLUDED.incarnation,structural_hash=EXCLUDED.structural_hash,summary=EXCLUDED.summary,conjunction_keys=EXCLUDED.conjunction_keys,published_at=clock_timestamp()
 WHERE old.structural_hash<>EXCLUDED.structural_hash OR old.incarnation<>EXCLUDED.incarnation OR old.conjunction_keys IS NULL`, ns, key, catalogStructure(s), b, keys)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		// Serializes schema publication only, never every raw write. Hot-tenant
		// schema churn remains a qualification gate; do not claim lock-free scale.
		_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_heads(namespace,tenant_key,tenant,revision) VALUES($1,$2,$3,1)
 ON CONFLICT(namespace,tenant_key) DO UPDATE SET revision=file_catalog_heads.revision+1 WHERE file_catalog_heads.tenant=EXCLUDED.tenant`, ns, catalogHash(tenant), tenant)
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET published_ready=true WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, key)
	return err
}

func publishedCatalogView(ctx context.Context, tx *sql.Tx, ns, tenant string) (string, error) {
	var full, incarnation string
	var rev int64
	err := tx.QueryRowContext(ctx, `SELECT tenant,revision,incarnation::text FROM qualification.file_catalog_heads WHERE namespace=$1 AND tenant_key=$2`, ns, catalogHash(tenant)).Scan(&full, &rev, &incarnation)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrCatalogSearchIncomplete
	}
	if err != nil {
		return "", err
	}
	if full != tenant {
		return "", ErrCatalogSearchIncomplete
	}
	return catalogHash("published-discovery-v1", ns, tenant, incarnation, fmt.Sprint(rev)), nil
}

// This version is an optimistic binding, not a lease/historical snapshot. An
// intervening schema publication rejects continuation instead of mixing views.
func (p *Plane) SearchPublishedCatalog(ctx context.Context, ns string, in CatalogSearchRequest) (*CatalogSearchResult, error) {
	return p.searchCatalogCollections(ctx, ns, in, true)
}

type PublishedCatalogFields struct {
	View                 string                         `json:"view"`
	LiveCoverageComplete bool                           `json:"live_coverage_complete"`
	Fields               map[string][]jsonprofile.Field `json:"fields"`
}

// Reads <=4 published schemas, never leaves/raw records. Counts are historical
// observations from the publication, not current aggregates or answer values.
func (p *Plane) ReadPublishedFields(ctx context.Context, ns, tenant, view string, collections []string) (*PublishedCatalogFields, error) {
	if !namespacePattern.MatchString(ns) || !validCatalogCursor(view) || view == "" || len(collections) < 1 || len(collections) > 4 {
		return nil, ErrCatalogPage
	}
	seen := map[string]bool{}
	for _, c := range collections {
		if (jsonprofile.Collection{TenantID: tenant, CollectionID: c}).Validate() != nil || seen[c] {
			return nil, ErrCatalogPage
		}
		seen[c] = true
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	actual, err := publishedCatalogView(ctx, tx, ns, tenant)
	if err != nil {
		return nil, err
	}
	if actual != view {
		return nil, ErrCatalogView
	}
	out := &PublishedCatalogFields{View: view, Fields: map[string][]jsonprofile.Field{}}
	var gap bool
	if err = tx.QueryRowContext(ctx, catalogPublishedGapsSQL, ns, catalogHash(tenant)).Scan(&gap); err != nil {
		return nil, err
	}
	out.LiveCoverageComplete = !gap
	for _, col := range collections {
		var raw []byte
		var fullTenant, fullCol string
		err = tx.QueryRowContext(ctx, `SELECT tenant,collection,summary FROM qualification.file_catalog_published WHERE namespace=$1 AND collection_key=$2`, ns, catalogHash(tenant, col)).Scan(&fullTenant, &fullCol, &raw)
		if err != nil {
			return nil, err
		}
		var s jsonprofile.Summary
		if fullTenant != tenant || fullCol != col || len(raw) > 1<<20 || json.Unmarshal(raw, &s) != nil || !s.Complete || len(s.Fields) > 64 || s.Source.Collection != (jsonprofile.Collection{TenantID: tenant, CollectionID: col}) {
			return nil, ErrCatalogSearchIncomplete
		}
		out.Fields[col] = s.Fields
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(b) > CatalogPageBytes {
		return nil, ErrCatalogPage
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}
