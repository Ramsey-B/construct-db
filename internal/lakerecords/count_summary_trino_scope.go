package lakerecords

import (
	"context"
	"encoding/json"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryScopeDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_scope_jobs (
 namespace TEXT NOT NULL,admission TEXT NOT NULL,job TEXT NOT NULL,
 definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),
 PRIMARY KEY(namespace,admission),UNIQUE(namespace,job),
 FOREIGN KEY(namespace,admission) REFERENCES lake_admission.trino_summary_admissions(namespace,id),
 FOREIGN KEY(namespace,job) REFERENCES lake_admission.trino_summary_jobs(namespace,id)
);
-- A SELECT-only connector reads this metadata view, never the corpus or pin
-- tokens. Namespace/admission predicates use the entries' leading primary key.
-- Underlying rows are immutable once execution owns the header.
CREATE OR REPLACE VIEW lake_admission.trino_summary_scope_export AS
 SELECT e.namespace,e.admission,a.tenant,a.source_root,a.input_root,e.ordinal,
 e.collection_hash AS scope_hash,e.checksum AS entry_checksum,
 (convert_from(e.definition,'UTF8')::jsonb)->'Input'->>'Collection' AS collection,
 (convert_from(e.definition,'UTF8')::jsonb)->'Input'->'Table'->>'Catalog' AS source_catalog,
 (convert_from(e.definition,'UTF8')::jsonb)->'Input'->'Table'->>'Schema' AS source_schema,
 (convert_from(e.definition,'UTF8')::jsonb)->'Input'->'Table'->>'Table' AS source_table,
 (convert_from(e.definition,'UTF8')::jsonb)->'Source'->'occurrences'->>'table_uuid' AS source_uuid,
 ((convert_from(e.definition,'UTF8')::jsonb)->'Input'->>'SnapshotID')::bigint AS source_snapshot
 FROM lake_admission.trino_summary_admission_entries e
 JOIN lake_admission.trino_summary_admissions a ON a.namespace=e.namespace AND a.id=e.admission
 JOIN lake_admission.trino_summary_scope_jobs j ON j.namespace=e.namespace AND j.admission=e.admission
 WHERE a.state='executing' AND a.captured=a.expected AND a.cleaned=0;
`

// TrinoSummaryScopeJob transfers ownership of the sealed admission to execution.
// Holds remain in the indexed admission rows; transferring them never rewrites or
// loads the full set. Neither lease expiry nor a failed CTAS permits abandonment.
type TrinoSummaryScopeJob struct {
	Version     int
	ID, Binding string
	Input       trino.SummaryScopeInput
	Table       trino.TableName
}

func (a *Admission) BeginTrinoSummaryScopeJob(ctx context.Context, admission, controlCatalog string) (out TrinoSummaryScopeJob, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(admission) || !identifier.MatchString(controlCatalog) {
		return out, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	s, err := a.trinoSummaryAdmission(ctx, tx, admission, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if (s.State != "sealed" && s.State != "executing") || s.Expected <= 0 || s.Captured != s.Expected || s.Cleaned != 0 {
		return out, ErrConflict
	}
	out.Version = 1
	out.Input = trino.SummaryScopeInput{ControlCatalog: controlCatalog, Namespace: a.namespace, Tenant: s.Tenant, Admission: s.ID, SourceRoot: s.SourceRoot, InputRoot: s.InputRoot, Count: s.Expected}
	identity, _ := json.Marshal([]any{"trino-summary-scope-job-v1", out.Input})
	out.ID = hashString(string(identity))
	out.Table = trino.TableName{Catalog: s.Catalog, Schema: s.Schema, Table: "tss_" + out.ID[:52]}
	out.Binding, err = trino.SummaryScopeBinding(out.Input, out.Table)
	if err != nil {
		return out, err
	}
	wire, err := json.Marshal(out)
	if err != nil || len(wire) > 65536 {
		return out, ErrEvidence
	}
	if s.State == "executing" {
		var stored []byte
		if err = tx.QueryRowContext(ctx, `SELECT definition FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1 AND admission=$2`, a.namespace, admission).Scan(&stored); err != nil {
			return out, err
		}
		if string(stored) != string(wire) {
			return out, ErrConflict
		}
		return out, tx.Commit()
	}
	if err = trino.EnrollSummaryJob(ctx, tx, a.namespace, out.ID, out.Binding); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_scope_jobs(namespace,admission,job,definition) VALUES($1,$2,$3,$4)`, a.namespace, admission, out.ID, wire); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='executing' WHERE namespace=$1 AND id=$2`, a.namespace, admission); err != nil {
		return out, err
	}
	return out, tx.Commit()
}
