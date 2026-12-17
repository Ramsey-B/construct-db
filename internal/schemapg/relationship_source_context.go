package schemapg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func (r *Repository) RelationshipSourceContext(ctx context.Context, tenant string, left, right schemacatalog.RelationEndpoint) (out schemacatalog.RelationshipSourceContext, resultErr error) {
	out = schemacatalog.AssessSourceContextClaims(nil, nil)
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: left.Collection}).Validate() != nil ||
		(jsonprofile.Collection{TenantID: tenant, CollectionID: right.Collection}).Validate() != nil || left.Generation < 1 || right.Generation < 1 {
		return out, schemacatalog.ErrSearch
	}
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	read := func(endpoint schemacatalog.RelationEndpoint) (map[string]map[string]bool, error) {
		var catalog int64
		var version int
		err := tx.QueryRowContext(ctx, `SELECT catalog_id,discovery_version FROM json_schema.current
WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND revision=$4`, r.namespace, tenant, endpoint.Collection, endpoint.Generation).Scan(&catalog, &version)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, schemacatalog.ErrConflict
		}
		if err != nil {
			return nil, err
		}
		if version != jsonprofile.DiscoveryVersion {
			return nil, schemacatalog.ErrNotReady
		}
		rows, err := tx.QueryContext(ctx, `SELECT source_context_key,source_context_signature FROM json_schema.discovery_fields
WHERE catalog_id=$1 AND source_context_key<>'' ORDER BY source_context_key,field_id`, catalog)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		claims := map[string]map[string]bool{}
		for rows.Next() {
			var key string
			var raw []byte
			if err = rows.Scan(&key, &raw); err != nil {
				return nil, err
			}
			var hashes []string
			if json.Unmarshal(raw, &hashes) != nil || len(hashes) == 0 || len(hashes) > 4 {
				return nil, schemacatalog.ErrNotReady
			}
			if claims[key] == nil {
				claims[key] = map[string]bool{}
			}
			for i, hash := range hashes {
				decoded, decodeErr := hex.DecodeString(hash)
				if decodeErr != nil || len(decoded) != sha256.Size || i > 0 && hashes[i-1] >= hash {
					return nil, schemacatalog.ErrNotReady
				}
				claims[key][hash] = true
			}
		}
		return claims, rows.Err()
	}
	lc, err := read(left)
	if err != nil {
		return out, err
	}
	rc, err := read(right)
	if err != nil {
		return out, err
	}
	out = schemacatalog.AssessSourceContextClaims(lc, rc)
	if !out.Valid() {
		return schemacatalog.RelationshipSourceContext{}, schemacatalog.ErrNotReady
	}
	if err = tx.Commit(); err != nil {
		return schemacatalog.RelationshipSourceContext{}, err
	}
	return out, nil
}

var _ schemacatalog.RelationshipSourceContextReader = (*Repository)(nil)
