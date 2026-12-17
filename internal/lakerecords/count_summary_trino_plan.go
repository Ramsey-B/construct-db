package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryPlanDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_plans (
 namespace TEXT NOT NULL,id TEXT NOT NULL,admission TEXT NOT NULL,
 definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),checksum TEXT NOT NULL,
 planned_cuts BIGINT NOT NULL DEFAULT 0 CHECK(planned_cuts>=0),
 planned_sources BIGINT NOT NULL DEFAULT 0 CHECK(planned_sources>=0),
 planned BOOLEAN NOT NULL DEFAULT false,
 PRIMARY KEY(namespace,id),UNIQUE(namespace,admission),
 FOREIGN KEY(namespace,id) REFERENCES lake_admission.trino_summary_jobs(namespace,id),
 FOREIGN KEY(namespace,admission) REFERENCES lake_admission.trino_summary_scope_jobs(namespace,admission)
);
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_batches (
 namespace TEXT NOT NULL,plan TEXT NOT NULL,after_cut BIGINT NOT NULL CHECK(after_cut>=0),job TEXT NOT NULL,
 definition BYTEA NOT NULL CHECK(octet_length(definition)<=1048576),checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,plan,after_cut),UNIQUE(namespace,job),
 FOREIGN KEY(namespace,plan) REFERENCES lake_admission.trino_summary_plans(namespace,id),
 FOREIGN KEY(namespace,job) REFERENCES lake_admission.trino_summary_jobs(namespace,id)
);`

// Planned means every physical cut was enrolled exactly once; it does NOT mean
// executed or publishable. Outputs remain private until a full-generation gate.
type TrinoSummaryPlan struct {
	ID, Binding, Admission      string
	Input                       trino.SummaryCutIndexInput
	Table                       trino.TableName
	PageSize                    int
	PlannedCuts, PlannedSources int64
	Planned                     bool
}

type TrinoSummaryBatch struct {
	ID, Binding, Plan, SourceProof string
	After, Through, Collections    int64
	Input                          trino.SummaryInput
	Stage                          trino.SummaryStage
}

// A completed metadata receipt is immutable and bounded. Lease ownership is not
// needed to consume it; any subsequent write is a different job/binding.
func (a *Admission) trinoMetadataReceipt(ctx context.Context, q countSourceRowQuery, id string) (trino.Result, error) {
	var r trino.Result
	var wire []byte
	err := q.QueryRowContext(ctx, `SELECT result FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND ordinal=0`, a.namespace, id).Scan(&wire)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(wire) == 0 {
		return r, ErrConflict
	}
	if err != nil {
		return r, err
	}
	if len(wire) > 65536 || json.Unmarshal(wire, &r) != nil || r.CatalogCommit == nil || r.CatalogCommit.TableUUID == "" || r.CatalogCommit.SnapshotID <= 0 || r.UpdateCount == nil || *r.UpdateCount <= 0 {
		return r, ErrEvidence
	}
	return r, nil
}

// BeginTrinoSummaryPlan uses only the durable scope-job receipt, never a caller's
// source list or snapshot claim. No engine IO runs inside the transaction.
func (a *Admission) BeginTrinoSummaryPlan(ctx context.Context, admission string, pageSize int) (out TrinoSummaryPlan, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(admission) || pageSize < 1 || pageSize > 128 {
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
	if s.State != "executing" || s.Cleaned != 0 || s.Captured != s.Expected {
		return out, ErrConflict
	}
	var wire []byte
	var scope TrinoSummaryScopeJob
	if err = tx.QueryRowContext(ctx, `SELECT definition FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1 AND admission=$2`, a.namespace, admission).Scan(&wire); err != nil {
		return out, err
	}
	if len(wire) > 65536 || json.Unmarshal(wire, &scope) != nil || scope.Input.Admission != admission || scope.Input.Namespace != a.namespace || scope.Input.SourceRoot != s.SourceRoot || scope.Input.InputRoot != s.InputRoot || scope.Input.Count != s.Expected {
		return out, ErrEvidence
	}
	receipt, err := a.trinoMetadataReceipt(ctx, tx, scope.ID)
	if err != nil {
		return out, err
	}
	if *receipt.UpdateCount != s.Expected {
		return out, ErrEvidence
	}
	out.Admission = admission
	out.PageSize = pageSize
	out.Input = trino.SummaryCutIndexInput{Namespace: a.namespace, SourceRoot: s.SourceRoot, ScopeUUID: receipt.CatalogCommit.TableUUID, Scopes: trino.SummaryScopeCut{Table: scope.Table, SnapshotID: receipt.CatalogCommit.SnapshotID}, Count: s.Expected}
	identity, _ := json.Marshal([]any{"trino-summary-plan-v1", admission, out.Input, pageSize})
	out.ID = hashString(string(identity))
	out.Table = trino.TableName{Catalog: s.Catalog, Schema: s.Schema, Table: "tsc_" + out.ID[:52]}
	out.Binding, err = trino.SummaryCutIndexBinding(out.Input, out.Table)
	if err != nil {
		return out, err
	}
	var prior string
	err = tx.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND admission=$2`, a.namespace, admission).Scan(&prior)
	if err == nil {
		if prior != out.ID {
			return out, ErrConflict
		}
		out, err = a.trinoSummaryPlan(ctx, tx, prior, "")
		if err != nil {
			return out, err
		}
		return out, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	wire, _ = json.Marshal(out)
	if err = trino.EnrollSummaryJob(ctx, tx, a.namespace, out.ID, out.Binding); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_plans(namespace,id,admission,definition,checksum) VALUES($1,$2,$3,$4,$5)`, a.namespace, out.ID, admission, wire, hashString(string(wire))); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

func (a *Admission) trinoSummaryPlan(ctx context.Context, q countSourceRowQuery, id, lock string) (out TrinoSummaryPlan, err error) {
	var wire []byte
	var checksum string
	var cuts, sources int64
	var planned bool
	err = q.QueryRowContext(ctx, `SELECT definition,checksum,planned_cuts,planned_sources,planned FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND id=$2 `+lock, a.namespace, id).Scan(&wire, &checksum, &cuts, &sources, &planned)
	if err != nil {
		return out, err
	}
	if len(wire) > 65536 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &out) != nil || out.ID != id || out.PageSize < 1 || out.PageSize > 128 || out.Input.Namespace != a.namespace {
		return out, ErrEvidence
	}
	binding, e := trino.SummaryCutIndexBinding(out.Input, out.Table)
	if e != nil || binding != out.Binding || sources > out.Input.Count || cuts > sources || planned && sources != out.Input.Count {
		return out, ErrEvidence
	}
	out.PlannedCuts, out.PlannedSources, out.Planned = cuts, sources, planned
	return out, nil
}

func (a *Admission) TrinoSummaryPlan(ctx context.Context, id string) (TrinoSummaryPlan, error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) {
		return TrinoSummaryPlan{}, ErrEvidence
	}
	return a.trinoSummaryPlan(ctx, a.control, id, "")
}

func (a *Admission) trinoSummaryBatch(ctx context.Context, q countSourceRowQuery, plan string, after int64) (out TrinoSummaryBatch, err error) {
	var wire []byte
	var checksum string
	err = q.QueryRowContext(ctx, `SELECT definition,checksum FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2 AND after_cut=$3`, a.namespace, plan, after).Scan(&wire, &checksum)
	if err != nil {
		return out, err
	}
	if len(wire) > 1<<20 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &out) != nil || out.Plan != plan || out.After != after || out.Input.Namespace != a.namespace {
		return out, ErrEvidence
	}
	binding, e := trino.SummaryBinding(out.Input, out.Stage, out.SourceProof)
	if e != nil || binding != out.Binding {
		return out, ErrEvidence
	}
	return out, nil
}

type trinoPlanQueryer interface {
	QueryObserved(context.Context, string, func(string) error) (trino.Result, error)
}

// PlanTrinoSummaryBatch atomically enrolls the next bounded SQL batch. Lost
// acknowledgments replay from control without another engine read. The cursor,
// complete collection cardinality and job enrollment advance in one transaction.
// All source holds stay with the parent admission, including across worker loss.
func (a *Admission) PlanTrinoSummaryBatch(ctx context.Context, id string, after int64, client trinoPlanQueryer) (out TrinoSummaryBatch, err error) {
	if after < 0 || client == nil {
		return out, ErrEvidence
	}
	p, err := a.TrinoSummaryPlan(ctx, id)
	if err != nil {
		return out, err
	}
	if after < p.PlannedCuts {
		return a.trinoSummaryBatch(ctx, a.control, id, after)
	}
	if p.Planned || after != p.PlannedCuts {
		return out, ErrConflict
	}
	index, err := a.trinoMetadataReceipt(ctx, a.control, p.ID)
	if err != nil {
		return out, err
	}
	if *index.UpdateCount > p.Input.Count {
		return out, ErrEvidence
	}
	cuts, err := trino.ReadSummaryPhysicalCuts(ctx, client, p.Table, index.CatalogCommit.SnapshotID, after, *index.UpdateCount, p.PageSize)
	if err != nil {
		return out, err
	}
	s, err := a.TrinoSummaryAdmission(ctx, p.Admission)
	if err != nil {
		return out, err
	}
	out, err = makeTrinoSummaryBatch(p, s.Tenant, index.CatalogCommit, after, cuts)
	if err != nil {
		return out, err
	}
	wire, _ := json.Marshal(out)
	if len(wire) > 1<<20 {
		return out, ErrQueryBudget
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	s, err = a.trinoSummaryAdmission(ctx, tx, p.Admission, "FOR SHARE")
	if err != nil {
		return out, err
	}
	if s.State != "executing" || s.Cleaned != 0 {
		return out, ErrConflict
	}
	current, err := a.trinoSummaryPlan(ctx, tx, id, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if after < current.PlannedCuts {
		prior, e := a.trinoSummaryBatch(ctx, tx, id, after)
		if e != nil {
			return out, e
		}
		if prior.ID != out.ID {
			return out, ErrConflict
		}
		return prior, tx.Commit()
	}
	if after != current.PlannedCuts || current.Planned || out.Collections > p.Input.Count-current.PlannedSources {
		return out, ErrConflict
	}
	sources := current.PlannedSources + out.Collections
	sealed := out.Through == *index.UpdateCount
	if out.Through > *index.UpdateCount || sealed && sources != p.Input.Count || !sealed && sources >= p.Input.Count {
		return out, ErrEvidence
	}
	if err = trino.EnrollSummaryJob(ctx, tx, a.namespace, out.ID, out.Binding); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_batches(namespace,plan,after_cut,job,definition,checksum) VALUES($1,$2,$3,$4,$5,$6)`, a.namespace, id, after, out.ID, wire, hashString(string(wire))); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_plans SET planned_cuts=$3,planned_sources=$4,planned=$5 WHERE namespace=$1 AND id=$2`, a.namespace, id, out.Through, sources, sealed); err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// Long valid tenant/identifier strings must not create a job whose SQL cannot be
// submitted. Shrink only the current page; the unconsumed suffix is read next.
func makeTrinoSummaryBatch(p TrinoSummaryPlan, tenant string, index *trino.SummaryTableCommit, after int64, cuts []trino.SummaryPhysicalCut) (TrinoSummaryBatch, error) {
	for n := len(cuts); n > 0; n /= 2 {
		out := TrinoSummaryBatch{Plan: p.ID, After: after, Through: after + int64(n), Input: trino.SummaryInput{Tenant: tenant, Namespace: p.Input.Namespace, Scopes: &p.Input.Scopes}}
		for _, cut := range cuts[:n] {
			if cut.Collections <= 0 || cut.Collections > p.Input.Count-out.Collections {
				return out, ErrEvidence
			}
			out.Collections += cut.Collections
			out.Input.Sources = append(out.Input.Sources, cut.Source)
		}
		proof, _ := json.Marshal([]any{"trino-summary-batch-v1", p.ID, index, p.Input.SourceRoot, after, cuts[:n]})
		out.SourceProof = hashString(string(proof))
		out.ID = hashString("trino-summary-batch/" + out.SourceProof)
		table := func(prefix string) trino.TableName {
			return trino.TableName{Catalog: p.Table.Catalog, Schema: p.Table.Schema, Table: prefix + out.ID[:52]}
		}
		out.Stage = trino.SummaryStage{Members: table("tbm_"), Values: table("tbv_"), Fields: table("tbf_")}
		var err error
		out.Binding, err = trino.SummaryBinding(out.Input, out.Stage, out.SourceProof)
		if errors.Is(err, trino.ErrSummaryPlanBudget) {
			continue
		}
		if err != nil {
			return out, err
		}
		wire, _ := json.Marshal(out)
		if len(wire) > 1<<20 {
			continue
		}
		return out, nil
	}
	return TrinoSummaryBatch{}, ErrQueryBudget
}
