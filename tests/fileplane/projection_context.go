package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

const projectionContextEvidence = "current-projection-contract; no observed counts, cardinality or ranges"

// This is a typed execution contract, NOT a ready inferred catalog. Exact
// publication-maintained completeness proves every live record was projected
// under these immutable definitions. Unknown/unprojected fields remain absent.
func projectionRelationContext(ctx context.Context, tx *sql.Tx, ns, tenant string, r CollectionRelation) (RelationalContext, error) {
	out := RelationalContext{Relation: r, Fields: map[string][]jsonprofile.Field{}, Evidence: projectionContextEvidence}
	if !namespacePattern.MatchString(ns) || !relationValid(tenant, r) {
		return out, ErrRelational
	}
	var generation, covered, route int64
	err := tx.QueryRowContext(ctx, `SELECT a.generation,c.generation,d.version FROM qualification.file_collection_authority a JOIN qualification.file_projection_coverage_domains c USING(namespace) JOIN qualification.file_routing_domains d USING(namespace) WHERE namespace=$1`, ns).Scan(&generation, &covered, &route)
	if errors.Is(err, sql.ErrNoRows) {
		return out, ErrRelational
	}
	if err != nil {
		return out, err
	}
	if generation != covered {
		return out, ErrRelational
	}
	bindings := []string{"projection-context-v1", ns, tenant, r.ID, r.Left, r.Right, r.LeftField, r.RightField, r.Description, fmt.Sprint(generation), fmt.Sprint(route)}
	for _, col := range []string{r.Left, r.Right} {
		var b []byte
		var fingerprint string
		var live, incomplete int64
		err = tx.QueryRowContext(ctx, `SELECT d.definition,c.fingerprint,c.live,c.incomplete FROM qualification.file_string_projections d JOIN qualification.file_projection_coverage c USING(namespace,tenant,collection) JOIN qualification.file_collections e USING(namespace,tenant,collection) WHERE d.namespace=$1 AND d.tenant=$2 AND d.collection=$3`, ns, tenant, col).Scan(&b, &fingerprint, &live, &incomplete)
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrRelational
		}
		if err != nil {
			return out, err
		}
		var d StringProjection
		if len(b) > 32768 || json.Unmarshal(b, &d) != nil || d.validate() != nil || d.Scope != (jsonprofile.Collection{TenantID: tenant, CollectionID: col}) || d.fingerprint() != fingerprint || live < 0 || incomplete != 0 {
			return out, ErrRelational
		}
		out.Fields[col] = projectionContractFields(d)
		bindings = append(bindings, fingerprint, fmt.Sprint(live))
	}
	out.View = "projection:" + catalogHash(bindings...)
	return out, nil
}

func projectionContractFields(d StringProjection) []jsonprofile.Field {
	fields := []jsonprofile.Field{}
	for _, path := range d.Paths {
		f := jsonprofile.Field{ID: catalogHash(d.Scope.TenantID, d.Scope.CollectionID, path), Path: path, Types: map[string]int64{"string": 0, "null": 0}}
		if d.Array != "" && strings.HasPrefix(path, d.Array+"[]") {
			f.ArrayAncestors = []string{d.Array}
		}
		fields = append(fields, f)
	}
	if d.Array != "" {
		fields = append(fields, jsonprofile.Field{ID: catalogHash(d.Scope.TenantID, d.Scope.CollectionID, d.Array), Path: d.Array, Types: map[string]int64{"array": 0, "null": 0}})
	}
	return fields
}
