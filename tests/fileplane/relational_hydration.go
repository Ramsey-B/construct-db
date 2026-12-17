package fileplane

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

// Selection is bounded before any raw-file planning or raw SQL. An extra ID is
// a refusal, not a page silently labeled complete. Opaque caller IDs are escaped
// only by the compiler and never placed in model context.
func selectedRecordIDs(rows [][]json.RawMessage) ([]string, error) {
	if len(rows) > 64 {
		return nil, ErrRelational
	}
	ids := make([]string, 0, len(rows))
	seen := map[string]bool{}
	for _, row := range rows {
		var id string
		if len(row) != 1 || json.Unmarshal(row[0], &id) != nil || seen[id] || (jsonprofile.Collection{TenantID: "validation", CollectionID: id}).Validate() != nil {
			return nil, ErrRelational
		}
		seen[id] = true
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

func verifyHydratedIDs(rows [][]json.RawMessage, ids []string) error {
	if len(rows) != len(ids) {
		return ErrRelational
	}
	for i, row := range rows {
		var id string
		if len(row) != 2 || json.Unmarshal(row[0], &id) != nil || id != ids[i] {
			return ErrRelational
		}
	}
	return nil
}

func hydrationSQL(ns, tenant, collection string, snapshot int64, routes map[string]string) (string, error) {
	if !namespacePattern.MatchString(ns) || snapshot <= 0 || len(routes) == 0 || len(routes) > 64 || (jsonprofile.Collection{TenantID: tenant, CollectionID: collection}).Validate() != nil {
		return "", ErrRelational
	}
	groups := map[string][]string{}
	for id, slice := range routes {
		if _, e := (jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, RecordID: id}).Encoding(); e != nil || slice == "" {
			return "", ErrRelational
		}
		groups[slice] = append(groups[slice], sqlString(id))
	}
	if len(groups) > 16 {
		return "", ErrRelational
	}
	var clauses []string
	for slice, ids := range groups {
		sort.Strings(ids)
		clauses = append(clauses, "(slice="+sqlString(slice)+" AND id IN ("+strings.Join(ids, ",")+"))")
	}
	sort.Strings(clauses)
	return fmt.Sprintf("SELECT id,body FROM lake.%s.raw FOR VERSION AS OF %d WHERE tenant=%s AND collection=%s AND (%s) ORDER BY id LIMIT 65", ns, snapshot, sqlString(tenant), sqlString(collection), strings.Join(clauses, " OR ")), nil
}

func (p *Plane) hydrateCollectionIDs(ctx context.Context, q *trino.Client, a *PreparedCollectionQuery, ids []string) (trino.Result, int, int64, error) {
	return p.hydrateCollectionIDsWithQuery(ctx, a, ids, q.Query)
}

func (p *Plane) hydrateCollectionIDsWithQuery(ctx context.Context, a *PreparedCollectionQuery, ids []string, run func(context.Context, string) (trino.Result, error)) (trino.Result, int, int64, error) {
	var empty trino.Result
	// <=64 IDs * 65 possible hash prefixes. Indexed directory equality probes,
	// not a scan of the tenant's routing leaves or a lookup against current head.
	var lookupIDs, prefixes []string
	for _, id := range ids {
		for _, prefix := range hashPrefixes(collectionRouteHash(a.collection, id)) {
			lookupIDs = append(lookupIDs, id)
			prefixes = append(prefixes, prefix)
		}
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT k.id,r.slice FROM unnest($4::text[],$5::text[]) k(id,prefix) JOIN qualification.file_routes r ON r.namespace=$1 AND r.tenant=$2 AND r.prefix=k.prefix WHERE r.born<=$3 AND (r.retired IS NULL OR r.retired>$3) LIMIT 65`, a.namespace, a.tenant, a.pair.RouteVersion, lookupIDs, prefixes)
	if err != nil {
		return empty, 0, 0, err
	}
	routes := map[string]string{}
	slices := map[string]bool{}
	for rows.Next() {
		var id, slice string
		if err = rows.Scan(&id, &slice); err != nil {
			break
		}
		if _, exists := routes[id]; exists {
			err = ErrRelational
			break
		}
		routes[id] = slice
		slices[slice] = true
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return empty, 0, 0, err
	}
	if len(routes) != len(ids) || len(slices) > 16 {
		return empty, 0, 0, ErrRelational
	}
	files := 0
	var bytes int64
	for slice := range slices {
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{a.namespace, "hydrate-admission", slice, map[string]string{"raw": a.pair.RawLocation, "items": a.pair.ItemsLocation}}, "raw")
		if e != nil {
			return empty, 0, 0, e
		}
		files += inv.Data + inv.Deletes
		bytes += inv.FileBytes
		if a.InputFiles+files > 32 || a.InputBytes+bytes > 8<<20 {
			return empty, 0, 0, ErrRelational
		}
	}
	statement, err := hydrationSQL(a.namespace, a.tenant, a.collection, a.pair.RawSnapshot, routes)
	if err != nil {
		return empty, 0, 0, err
	}
	result, err := run(ctx, statement)
	return result, files, bytes, err
}
