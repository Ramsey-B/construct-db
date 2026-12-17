package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

const CatalogPageBytes = 32 << 10

var ErrCatalogPage = errors.New("catalog request or response budget")
var ErrCatalogView = errors.New("catalog view changed; restart pagination")
var ErrCatalogUnenrolled = errors.New("catalog domain not enrolled; historical backfill required")

type CatalogRequest struct {
	Tenant       string
	Collections  []string // explicit authorized collection selection; max four
	Match        string   // case-insensitive AND of at most eight path terms; not SQL
	Limit        int      // one to sixteen fields
	AfterFieldID string
	View         string // required with AfterFieldID; bound to scope, match and root states
}
type CatalogScopeCard struct {
	CollectionKey   string   `json:"collection_key"`
	Collection      string   `json:"collection"`
	Generation      int64    `json:"generation"`
	Status          string   `json:"status"`
	Complete        bool     `json:"coverage_complete"`
	RecordsProfiled int64    `json:"records_profiled"`
	Reasons         []string `json:"reasons,omitempty"`
}
type CatalogFieldCard struct {
	CollectionKey string            `json:"collection_key"`
	Field         jsonprofile.Field `json:"field"`
}
type CatalogPage struct {
	View         string             `json:"view"`
	Scopes       []CatalogScopeCard `json:"scopes"`
	Fields       []CatalogFieldCard `json:"fields"`
	More         bool               `json:"more"`
	AfterFieldID string             `json:"after_field_id,omitempty"`
}

func validCatalogCursor(s string) bool {
	return s == "" || (len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "")
}

// ReadCatalog returns only public field cards from <=4 materialized roots. It
// never reads raw records, private hashes or all leaf summaries. This is a Go
// planner boundary; authentication/HTTP integration remains outside this module.
// Tenant and collection scope must come from server authorization, not the LLM.
func (p *Plane) ReadCatalog(ctx context.Context, ns string, request CatalogRequest) (*CatalogPage, error) {
	if !namespacePattern.MatchString(ns) || len(request.Collections) < 1 || len(request.Collections) > 4 || request.Limit < 1 || request.Limit > 16 || len(request.Match) > 128 || !utf8.ValidString(request.Match) || len(strings.Fields(request.Match)) > 8 || !validCatalogCursor(request.AfterFieldID) || !validCatalogCursor(request.View) || (request.AfterFieldID != "" && request.View == "") {
		return nil, ErrCatalogPage
	}
	var keys []string
	scopes := map[string]jsonprofile.Collection{}
	for _, collection := range request.Collections {
		scope := jsonprofile.Collection{TenantID: request.Tenant, CollectionID: collection}
		if err := scope.Validate(); err != nil {
			return nil, err
		}
		key := catalogHash(scope.TenantID, scope.CollectionID)
		if _, ok := scopes[key]; ok {
			return nil, ErrCatalogPage
		}
		keys = append(keys, key)
		scopes[key] = scope
	}
	sort.Strings(keys)
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	yes, err := catalogEnrolled(ctx, tx, ns)
	if err != nil {
		return nil, err
	}
	if !yes {
		return nil, ErrCatalogUnenrolled
	}
	var splitting bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1 AND tenant_key=$2)`, ns, catalogHash(request.Tenant)).Scan(&splitting); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.collection_key,c.tenant,c.collection,n.generation,n.status,n.reason,n.summary FROM qualification.file_catalog_collections c JOIN qualification.file_catalog_nodes n USING(namespace,collection_key) WHERE c.namespace=$1 AND c.collection_key=ANY($2::text[]) AND n.prefix=''`, ns, keys)
	if err != nil {
		return nil, err
	}
	page := &CatalogPage{Fields: []CatalogFieldCard{}}
	cards := map[string]CatalogScopeCard{}
	var candidates []CatalogFieldCard
	bindings := map[string]string{}
	for rows.Next() {
		var key, tenant, collection, status, reason string
		var generation int64
		var data []byte
		if err = rows.Scan(&key, &tenant, &collection, &generation, &status, &reason, &data); err != nil {
			break
		}
		if scopes[key] != (jsonprofile.Collection{TenantID: tenant, CollectionID: collection}) {
			err = jsonprofile.ErrEvidence
			break
		}
		card := CatalogScopeCard{CollectionKey: key, Collection: collection, Generation: generation, Status: status}
		bindings[key] = catalogHash(status, reason, string(data))
		if splitting {
			card.Status = "pending"
			card.Reasons = []string{"routing migration pending"}
		} else if status == "ready" {
			var summary jsonprofile.Summary
			if len(data) > 1<<20 {
				err = ErrCatalogPage
				break
			}
			if err = json.Unmarshal(data, &summary); err != nil {
				break
			}
			if summary.Source.Collection != scopes[key] || summary.Version != jsonprofile.Version || summary.Limits != catalogLimits() || len(summary.Fields) > 64 {
				err = jsonprofile.ErrEvidence
				break
			}
			card.Complete = summary.Complete
			card.RecordsProfiled = summary.RecordsProfiled
			card.Reasons = summary.Reasons
			for _, field := range summary.Fields {
				if catalogMatches(field.Path, request.Match) {
					candidates = append(candidates, CatalogFieldCard{key, field})
				}
			}
		} else if reason != "" {
			card.Reasons = []string{reason}
		}
		cards[key] = card
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	var binding []string
	binding = append(binding, ns, request.Tenant, request.Match)
	for _, key := range keys {
		card, ok := cards[key]
		if !ok {
			card = CatalogScopeCard{CollectionKey: key, Collection: scopes[key].CollectionID, Status: "unknown", Reasons: []string{"no tracked writes or catalog evidence"}}
		}
		page.Scopes = append(page.Scopes, card)
		b, _ := json.Marshal(card)
		binding = append(binding, key, string(b), bindings[key])
	}
	page.View = catalogHash(binding...)
	if request.View != "" && request.View != page.View {
		return nil, ErrCatalogView
	}
	return catalogFieldPage(page, request, candidates)
}

func catalogFieldPage(page *CatalogPage, request CatalogRequest, candidates []CatalogFieldCard) (*CatalogPage, error) {
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].Field.ID < candidates[j].Field.ID })
	for _, candidate := range candidates {
		if candidate.Field.ID <= request.AfterFieldID {
			continue
		}
		if len(page.Fields) == request.Limit {
			page.More = true
			break
		}
		previous := page.AfterFieldID
		page.Fields = append(page.Fields, candidate)
		page.AfterFieldID = candidate.Field.ID
		page.More = true // reserve continuation overhead before admitting a field
		encoded, e := json.Marshal(page)
		if e != nil {
			return nil, e
		}
		if len(encoded) > CatalogPageBytes {
			page.Fields = page.Fields[:len(page.Fields)-1]
			page.AfterFieldID = previous
			page.More = true
			break
		}
		page.More = false
	}
	if page.More && len(page.Fields) == 0 {
		return nil, ErrCatalogPage
	}
	encoded, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	if len(encoded) > CatalogPageBytes {
		return nil, ErrCatalogPage
	}
	return page, nil
}

type CatalogCollectionCard struct {
	Key        string `json:"key"`
	Collection string `json:"collection"`
}
type CatalogCollectionsPage struct {
	Collections []CatalogCollectionCard `json:"collections"`
	More        bool                    `json:"more"`
	AfterKey    string                  `json:"after_key,omitempty"`
}

// ListCatalogCollections is bounded keyset discovery of tracked collections,
// not a promise of complete registry/data coverage or a pinned multi-page view.
// Newly inserted keys behind the cursor require restarting discovery.
func (p *Plane) ListCatalogCollections(ctx context.Context, ns, tenant, after string, limit int) (*CatalogCollectionsPage, error) {
	if !namespacePattern.MatchString(ns) || !validCatalogCursor(after) || limit < 1 || limit > 32 {
		return nil, ErrCatalogPage
	}
	if err := (jsonprofile.Collection{TenantID: tenant, CollectionID: "validation"}).Validate(); err != nil {
		return nil, err
	}
	var enrolled bool
	if err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_catalog_domains WHERE namespace=$1)`, ns).Scan(&enrolled); err != nil {
		return nil, err
	}
	if !enrolled {
		return nil, ErrCatalogUnenrolled
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT collection_key,collection,tenant FROM qualification.file_catalog_collections WHERE namespace=$1 AND tenant_key=$2 AND collection_key>$3 ORDER BY collection_key LIMIT $4`, ns, catalogHash(tenant), after, limit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &CatalogCollectionsPage{Collections: []CatalogCollectionCard{}}
	for rows.Next() {
		var card CatalogCollectionCard
		var fullTenant string
		if err = rows.Scan(&card.Key, &card.Collection, &fullTenant); err != nil {
			return nil, err
		}
		if fullTenant != tenant {
			return nil, jsonprofile.ErrEvidence
		}
		if len(out.Collections) == limit {
			out.More = true
			break
		}
		previous := out.AfterKey
		out.Collections = append(out.Collections, card)
		out.AfterKey = card.Key
		out.More = true
		encoded, e := json.Marshal(out)
		if e != nil {
			return nil, e
		}
		if len(encoded) > CatalogPageBytes {
			out.Collections = out.Collections[:len(out.Collections)-1]
			out.AfterKey = previous
			break
		}
		out.More = false
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if out.More && len(out.Collections) == 0 {
		return nil, ErrCatalogPage
	}
	return out, nil
}
