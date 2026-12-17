package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const automationPolicyDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.automation_policies (
 scope BYTEA PRIMARY KEY, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), policy JSONB NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 CHECK(octet_length(policy::text)<=16384)
);
`

func (r *Repository) GetAutomationPolicy(ctx context.Context, tenant string) (schemacatalog.AutomationPolicy, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrSearch
	}
	var revision int64
	var raw []byte
	var updated time.Time
	err := r.db.QueryRowContext(ctx, `SELECT revision,policy,updated_at
FROM json_schema.automation_policies WHERE scope=$1 AND namespace=$2 AND tenant=$3`,
		r.discoveryScope(tenant), r.namespace, tenant).Scan(&revision, &raw, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		policy := schemacatalog.DefaultAutomationPolicy()
		return policy, nil
	}
	if err != nil {
		return schemacatalog.AutomationPolicy{}, err
	}
	var policy schemacatalog.AutomationPolicy
	if json.Unmarshal(raw, &policy) != nil {
		return policy, schemacatalog.ErrNotReady
	}
	policy.Revision, policy.UpdatedAt = revision, updated
	if policy.Validate() != nil {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrNotReady
	}
	return policy, nil
}

func (r *Repository) EmbeddingAutomationEnabled(ctx context.Context, tenant string) (bool, error) {
	policy, err := r.GetAutomationPolicy(ctx, tenant)
	return policy.EnrichmentEnabled && policy.EmbeddingsEnabled, err
}

func (r *Repository) SaveAutomationPolicy(ctx context.Context, tenant string, expected int64, policy schemacatalog.AutomationPolicy) (schemacatalog.AutomationPolicy, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil || expected < 0 {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrSearch
	}
	policy.Revision, policy.UpdatedAt = expected, time.Time{}
	if policy.Validate() != nil {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrSearch
	}
	raw, err := json.Marshal(policy)
	if err != nil || len(raw) > 16<<10 {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrSearch
	}
	var revision int64
	var updated time.Time
	if expected == 0 {
		err = r.db.QueryRowContext(ctx, `INSERT INTO json_schema.automation_policies
(scope,namespace,tenant,revision,policy) VALUES($1,$2,$3,1,$4)
ON CONFLICT DO NOTHING RETURNING revision,updated_at`,
			r.discoveryScope(tenant), r.namespace, tenant, raw).Scan(&revision, &updated)
	} else {
		err = r.db.QueryRowContext(ctx, `UPDATE json_schema.automation_policies
SET revision=revision+1,policy=$5,updated_at=now()
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND revision=$4
RETURNING revision,updated_at`,
			r.discoveryScope(tenant), r.namespace, tenant, expected, raw).Scan(&revision, &updated)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.AutomationPolicy{}, schemacatalog.ErrConflict
	}
	if err != nil {
		return schemacatalog.AutomationPolicy{}, err
	}
	policy.Revision, policy.UpdatedAt = revision, updated
	return policy, nil
}
