package schemapg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"jsonstorage/internal/schemacatalog"
)

const validationDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.validation_cache (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 slot INTEGER NOT NULL CHECK(slot>=0 AND slot<256), identity BYTEA NOT NULL,
 evidence BYTEA NOT NULL, checksum BYTEA NOT NULL,
 PRIMARY KEY(scope,slot), CHECK(octet_length(identity)<=60000),CHECK(octet_length(evidence)<=16384)
);
CREATE TABLE IF NOT EXISTS json_schema.declaration_fences (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 pair BYTEA NOT NULL, collections TEXT[] NOT NULL,
 PRIMARY KEY(scope,pair)
);
`

// Direct-mapped cache: at most 256 evidence rows per tenant/namespace, regardless
// of data versions or requests. Collisions evict hints, never change truth.
func (r *Repository) LoadValidation(ctx context.Context, v schemacatalog.ValidationIdentity) (out schemacatalog.ExactRelationshipEvidence, hit bool, err error) {
	id, e := v.Encode()
	if e != nil {
		return out, false, e
	}
	if len(id) > 60000 {
		return out, false, nil
	} // Cache budgets must not narrow valid query semantics.
	h := sha256.Sum256(id)
	var stored, b, sum []byte
	e = r.db.QueryRowContext(ctx, `SELECT identity,evidence,checksum FROM json_schema.validation_cache WHERE scope=$1 AND slot=$2 AND namespace=$3 AND tenant=$4`, r.discoveryScope(v.Tenant), int(h[0]), r.namespace, v.Tenant).Scan(&stored, &b, &sum)
	if errors.Is(e, sql.ErrNoRows) {
		return out, false, nil
	}
	if e != nil {
		return out, false, e
	}
	if !bytes.Equal(id, stored) || !bytes.Equal(sum, schemacatalog.ValidationDigest(stored, b)) || json.Unmarshal(b, &out) != nil || !out.Valid() {
		return schemacatalog.ExactRelationshipEvidence{}, false, nil
	}
	return out, true, nil
}
func (r *Repository) SaveValidation(ctx context.Context, v schemacatalog.ValidationIdentity, out schemacatalog.ExactRelationshipEvidence) error {
	id, e := v.Encode()
	if e != nil {
		return e
	}
	if !out.Valid() {
		return schemacatalog.ErrNotReady
	}
	if len(id) > 60000 {
		return nil
	}
	h := sha256.Sum256(id)
	b, e := json.Marshal(out)
	if e != nil {
		return e
	}
	_, e = r.db.ExecContext(ctx, `INSERT INTO json_schema.validation_cache(scope,namespace,tenant,slot,identity,evidence,checksum) VALUES($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT(scope,slot) DO UPDATE SET identity=EXCLUDED.identity,evidence=EXCLUDED.evidence,checksum=EXCLUDED.checksum WHERE validation_cache.namespace=EXCLUDED.namespace AND validation_cache.tenant=EXCLUDED.tenant`, r.discoveryScope(v.Tenant), r.namespace, v.Tenant, int(h[0]), id, b, schemacatalog.ValidationDigest(id, b))
	return e
}
func pairDigest(a, b string) []byte {
	if a > b {
		a, b = b, a
	}
	raw, _ := json.Marshal([]string{a, b})
	h := sha256.Sum256(raw)
	return h[:]
}
func (r *Repository) HasDeclaration(ctx context.Context, tenant, left, right string) (bool, error) {
	var yes bool
	e := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM json_schema.declaration_fences WHERE scope=$1 AND pair=$2 AND namespace=$3 AND tenant=$4)
OR EXISTS(SELECT 1 FROM json_schema.meaning WHERE scope=$1 AND namespace=$3 AND tenant=$4 AND kind='relation' AND collections @> ARRAY[$5,$6]::text[])`, r.discoveryScope(tenant), pairDigest(left, right), r.namespace, tenant, left, right).Scan(&yes)
	return yes, e
}
