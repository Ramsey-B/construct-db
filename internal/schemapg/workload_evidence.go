package schemapg

import (
	"context"
	"encoding/hex"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const workloadEvidenceDDL = `;
CREATE TABLE IF NOT EXISTS json_schema.workload_evidence (
 scope BYTEA NOT NULL, namespace TEXT NOT NULL, tenant TEXT NOT NULL,
 day DATE NOT NULL DEFAULT current_date, class TEXT NOT NULL,
 plan_fingerprint TEXT NOT NULL, capability TEXT NOT NULL,
 target_collection TEXT NOT NULL,
 collection_count INTEGER NOT NULL, relationship_count INTEGER NOT NULL,
 count BIGINT NOT NULL, total_latency_ms BIGINT NOT NULL,
 last_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY(scope,day,class,plan_fingerprint,capability,collection_count,relationship_count),
 CHECK(octet_length(class)<=64), CHECK(octet_length(plan_fingerprint) IN (0,64)),
 CHECK(octet_length(capability)<=64), CHECK(octet_length(target_collection)<=256),
 CHECK(collection_count BETWEEN 0 AND 16),
 CHECK(relationship_count BETWEEN 0 AND 15), CHECK(count>0), CHECK(total_latency_ms>=0)
);
ALTER TABLE json_schema.workload_evidence
 ADD COLUMN IF NOT EXISTS target_collection TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS workload_evidence_priority
 ON json_schema.workload_evidence(namespace,tenant,day,count DESC,last_seen DESC);
`

func validOutcomeAtom(value string) bool {
	if len(value) > 64 {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (r *Repository) RecordWorkloadOutcome(ctx context.Context, tenant string, in schemacatalog.WorkloadOutcome) error {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil ||
		!validOutcomeAtom(in.Class) || in.Class == "" || !validOutcomeAtom(in.Capability) ||
		len(in.TargetCollection) > 256 ||
		in.CollectionCount < 0 || in.CollectionCount > 16 ||
		in.RelationshipCount < 0 || in.RelationshipCount > 15 ||
		in.Latency < 0 || in.Latency > 24*time.Hour {
		return schemacatalog.ErrSearch
	}
	if in.TargetCollection != "" && (jsonprofile.Collection{TenantID: tenant, CollectionID: in.TargetCollection}).Validate() != nil {
		return schemacatalog.ErrSearch
	}
	if in.PlanFingerprint != "" {
		if len(in.PlanFingerprint) != 64 {
			return schemacatalog.ErrSearch
		}
		if _, err := hex.DecodeString(in.PlanFingerprint); err != nil {
			return schemacatalog.ErrSearch
		}
	}
	_, err := r.db.ExecContext(ctx, `INSERT INTO json_schema.workload_evidence
(scope,namespace,tenant,class,plan_fingerprint,capability,target_collection,collection_count,relationship_count,count,total_latency_ms)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,1,$10)
ON CONFLICT(scope,day,class,plan_fingerprint,capability,collection_count,relationship_count)
DO UPDATE SET count=workload_evidence.count+1,
 total_latency_ms=workload_evidence.total_latency_ms+excluded.total_latency_ms,
 target_collection=excluded.target_collection,last_seen=now()`,
		r.discoveryScope(tenant), r.namespace, tenant, in.Class, in.PlanFingerprint,
		in.Capability, in.TargetCollection, in.CollectionCount, in.RelationshipCount, in.Latency.Milliseconds())
	return err
}

func (r *Repository) ListWorkloadSignals(ctx context.Context, tenant string, limit int) ([]schemacatalog.WorkloadSignal, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil || limit < 1 || limit > 100 {
		return nil, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, `SELECT class,plan_fingerprint,capability,target_collection,
 collection_count,relationship_count,count,total_latency_ms,last_seen
FROM json_schema.workload_evidence
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND day>=current_date-interval '30 days'
ORDER BY count DESC,last_seen DESC,class,plan_fingerprint LIMIT $4`,
		r.discoveryScope(tenant), r.namespace, tenant, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []schemacatalog.WorkloadSignal{}
	for rows.Next() {
		var signal schemacatalog.WorkloadSignal
		var latencyMS int64
		if err = rows.Scan(&signal.Class, &signal.PlanFingerprint, &signal.Capability, &signal.TargetCollection,
			&signal.CollectionCount, &signal.RelationshipCount, &signal.Count,
			&latencyMS, &signal.LastSeen); err != nil {
			return nil, err
		}
		signal.TotalLatency = time.Duration(latencyMS) * time.Millisecond
		out = append(out, signal)
	}
	return out, rows.Err()
}

func (r *Repository) ListOptimizationNominations(ctx context.Context, tenant string, minimumCount int64, limit int) ([]schemacatalog.PhysicalOptimizationNomination, error) {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "metadata"}).Validate() != nil ||
		minimumCount < 2 || limit < 1 || limit > 100 {
		return nil, schemacatalog.ErrSearch
	}
	rows, err := r.db.QueryContext(ctx, `SELECT target_collection,plan_fingerprint,sum(count)
FROM json_schema.workload_evidence
WHERE scope=$1 AND namespace=$2 AND tenant=$3 AND day>=current_date-interval '30 days'
 AND class='answered' AND target_collection<>'' AND plan_fingerprint<>''
GROUP BY target_collection,plan_fingerprint HAVING sum(count)>=$4
ORDER BY sum(count) DESC,target_collection,plan_fingerprint LIMIT $5`,
		r.discoveryScope(tenant), r.namespace, tenant, minimumCount, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []schemacatalog.PhysicalOptimizationNomination{}
	for rows.Next() {
		var nomination schemacatalog.PhysicalOptimizationNomination
		nomination.Kind, nomination.Reason = "scalar_projection_candidate", "repeated_exact_plan"
		if err = rows.Scan(&nomination.TargetCollection, &nomination.PlanFingerprint, &nomination.ObservedCount); err != nil {
			return nil, err
		}
		out = append(out, nomination)
	}
	return out, rows.Err()
}
