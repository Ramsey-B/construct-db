package schemapg

import (
	"context"
	"database/sql"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const clarificationMemoryDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.clarification_memory (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 question_digest TEXT NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL,
 evidence TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(scope,question_digest,kind),
 CHECK(octet_length(question_digest)=64), CHECK(octet_length(kind)<=64),
 CHECK(octet_length(target)<=2048), CHECK(octet_length(evidence)<=2048)
);
`

func (r *Repository) GetClarificationSelection(ctx context.Context, tenant, digest, kind string) (schemacatalog.ClarificationSelection, bool, error) {
	var out schemacatalog.ClarificationSelection
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil ||
		len(digest) != 64 || kind == "" || len(kind) > 64 {
		return out, false, schemacatalog.ErrSearch
	}
	err := r.db.QueryRowContext(ctx, `SELECT question_digest,kind,target,evidence,updated_at
FROM json_schema.clarification_memory
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND question_digest=$4 AND kind=$5`,
		r.discoveryScope(tenant), r.namespace, tenant, digest, kind).
		Scan(&out.QuestionDigest, &out.Kind, &out.Target, &out.Evidence, &out.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return schemacatalog.ClarificationSelection{}, false, nil
	}
	return out, err == nil, err
}

func (r *Repository) SaveClarificationSelection(ctx context.Context, tenant string, in schemacatalog.ClarificationSelection) error {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil ||
		len(in.QuestionDigest) != 64 || in.Kind == "" || len(in.Kind) > 64 ||
		in.Target == "" || len(in.Target) > 2048 || in.Evidence == "" || len(in.Evidence) > 2048 {
		return schemacatalog.ErrSearch
	}
	_, err := r.db.ExecContext(ctx, `INSERT INTO json_schema.clarification_memory
(scope,namespace,tenant,question_digest,kind,target,evidence)
VALUES($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT(scope,question_digest,kind) DO UPDATE
SET target=excluded.target,evidence=excluded.evidence,updated_at=now()
WHERE clarification_memory.namespace=excluded.namespace AND clarification_memory.tenant=excluded.tenant`,
		r.discoveryScope(tenant), r.namespace, tenant, in.QuestionDigest, in.Kind, in.Target, in.Evidence)
	return err
}
