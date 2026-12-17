package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryAssemblyDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_assemblies (
 namespace TEXT NOT NULL,plan TEXT NOT NULL,
 assembled_cuts BIGINT NOT NULL DEFAULT 0 CHECK(assembled_cuts>=0),
 assembled_sources BIGINT NOT NULL DEFAULT 0 CHECK(assembled_sources>=0),
 outputs BYTEA CHECK(octet_length(outputs)<=65536),complete BOOLEAN NOT NULL DEFAULT false,
 PRIMARY KEY(namespace,plan),
 FOREIGN KEY(namespace,plan) REFERENCES lake_admission.trino_summary_plans(namespace,id)
);
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_assembly_steps (
 namespace TEXT NOT NULL,plan TEXT NOT NULL,after_cut BIGINT NOT NULL CHECK(after_cut>=0),job TEXT NOT NULL,
 definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,plan,after_cut),UNIQUE(namespace,job),
 FOREIGN KEY(namespace,plan) REFERENCES lake_admission.trino_summary_assemblies(namespace,plan),
 FOREIGN KEY(namespace,job) REFERENCES lake_admission.trino_summary_jobs(namespace,id)
);`

// Complete means a reconciled two-table output covers every planned physical
// cut. These private outputs are NOT serving authority and do not release holds.
type TrinoSummaryAssembly struct {
	Plan          string
	Cuts, Sources int64
	Outputs       [2]trino.SummaryAssemblyCut
	Complete      bool
}

type TrinoSummaryAssemblyStep struct {
	ID, Binding, Plan, Batch string
	Collections              int64
	Input                    trino.SummaryAssemblyInput
}

func (a *Admission) trinoSummaryAssembly(ctx context.Context, q countSourceRowQuery, plan, lock string) (out TrinoSummaryAssembly, err error) {
	out.Plan = plan
	var wire []byte
	err = q.QueryRowContext(ctx, `SELECT assembled_cuts,assembled_sources,outputs,complete FROM lake_admission.trino_summary_assemblies WHERE namespace=$1 AND plan=$2 `+lock, a.namespace, plan).Scan(&out.Cuts, &out.Sources, &wire, &out.Complete)
	if err != nil {
		return out, err
	}
	if out.Cuts == 0 {
		if out.Sources != 0 || len(wire) != 0 || out.Complete {
			return out, ErrEvidence
		}
	} else if out.Sources < out.Cuts || len(wire) > 65536 || json.Unmarshal(wire, &out.Outputs) != nil {
		return out, ErrEvidence
	}
	return out, nil
}

func (a *Admission) TrinoSummaryAssembly(ctx context.Context, plan string) (TrinoSummaryAssembly, error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(plan) {
		return TrinoSummaryAssembly{}, ErrEvidence
	}
	return a.trinoSummaryAssembly(ctx, a.control, plan, "")
}

func (a *Admission) trinoSummaryAssemblyStep(ctx context.Context, q countSourceRowQuery, plan string, after int64) (out TrinoSummaryAssemblyStep, err error) {
	var wire []byte
	var checksum string
	err = q.QueryRowContext(ctx, `SELECT definition,checksum FROM lake_admission.trino_summary_assembly_steps WHERE namespace=$1 AND plan=$2 AND after_cut=$3`, a.namespace, plan, after).Scan(&wire, &checksum)
	if err != nil {
		return out, err
	}
	if len(wire) > 65536 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &out) != nil || out.Plan != plan || out.Input.Plan != plan || out.Input.After != after || out.Input.Namespace != a.namespace || out.Collections <= 0 {
		return out, ErrEvidence
	}
	binding, e := trino.SummaryAssemblyBinding(out.Input)
	if e != nil || out.Binding != binding || out.ID != hashString("trino-summary-assembly/"+binding) {
		return out, ErrEvidence
	}
	return out, nil
}

// BeginTrinoSummaryAssemblyStep admits one already executed batch, in cut order.
// It never accepts caller-supplied source tables/counts or a completed prefix as
// a generation. Source catalog IO happens before the short control transaction.
func (a *Admission) BeginTrinoSummaryAssemblyStep(ctx context.Context, plan string, after int64, counts *trino.SummaryJournal, recover trino.SummaryRecovery) (out TrinoSummaryAssemblyStep, err error) {
	if a == nil || a.control == nil || after < 0 || !countSummaryHexDigest(plan) {
		return out, ErrEvidence
	}
	// Replay is metadata-only, including after later steps advanced the output.
	out, err = a.trinoSummaryAssemblyStep(ctx, a.control, plan, after)
	if err == nil {
		return out, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	p, err := a.TrinoSummaryPlan(ctx, plan)
	if err != nil {
		return out, err
	}
	if !p.Planned || after >= p.PlannedCuts {
		return out, ErrConflict
	}
	b, err := a.trinoSummaryBatch(ctx, a.control, plan, after)
	if err != nil {
		return out, err
	}
	if !counts.Matches(a.namespace, b.ID, b.Binding) || recover == nil || b.Through > p.PlannedCuts {
		return out, ErrEvidence
	}
	var sources [2]trino.SummaryAssemblyCut
	for i, table := range []trino.TableName{b.Stage.Values, b.Stage.Fields} {
		marker := counts.OwnerMarker(2 + i)
		r, e := recover(ctx, table, marker)
		if e != nil {
			return out, e
		}
		if r.CatalogCommit == nil || r.CatalogCommit.SnapshotID <= 0 || r.UpdateCount == nil || *r.UpdateCount < 0 {
			return out, ErrEvidence
		}
		sources[i] = trino.SummaryAssemblyCut{Table: table, Commit: *r.CatalogCommit, Rows: *r.UpdateCount, Marker: marker}
	}
	err = counts.WithCompleted(ctx, func(tx *sql.Tx, receipts []trino.Result) error {
		// Reconcile actual count output with the completed six-operation job.
		var invalid int64
		if !trinoReceiptInteger(receipts[1], &invalid) || invalid != 0 {
			return ErrEvidence
		}
		for i, s := range sources {
			var snapshot int64
			if !trinoReceiptInteger(receipts[4+i], &snapshot) || snapshot != s.Commit.SnapshotID || receipts[2+i].UpdateCount == nil || *receipts[2+i].UpdateCount != s.Rows {
				return ErrEvidence
			}
		}
		admission, e := a.trinoSummaryAdmission(ctx, tx, p.Admission, "FOR SHARE")
		if e != nil {
			return e
		}
		if admission.State != "executing" || admission.Cleaned != 0 {
			return ErrConflict
		}
		if _, e = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_assemblies(namespace,plan) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, plan); e != nil {
			return e
		}
		state, e := a.trinoSummaryAssembly(ctx, tx, plan, "FOR UPDATE")
		if e != nil {
			return e
		}
		prior, e := a.trinoSummaryAssemblyStep(ctx, tx, plan, after)
		if e == nil {
			out = prior
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if state.Complete || state.Cuts != after || b.Collections > p.PlannedSources-state.Sources {
			return ErrConflict
		}
		in := trino.SummaryAssemblyInput{Namespace: a.namespace, Plan: plan, After: after, Through: b.Through, Sources: sources, MetadataRetentionVersion: 1}
		in.Targets = [2]trino.TableName{{Catalog: p.Table.Catalog, Schema: p.Table.Schema, Table: "tav_" + plan[:52]}, {Catalog: p.Table.Catalog, Schema: p.Table.Schema, Table: "taf_" + plan[:52]}}
		if after > 0 {
			in.Previous = &state.Outputs
			first, e := a.trinoSummaryAssemblyStep(ctx, tx, plan, 0)
			if e != nil {
				return e
			}
			in.MetadataRetentionVersion = first.Input.MetadataRetentionVersion
		}
		binding, e := trino.SummaryAssemblyBinding(in)
		if e != nil {
			return e
		}
		out = TrinoSummaryAssemblyStep{ID: hashString("trino-summary-assembly/" + binding), Binding: binding, Plan: plan, Batch: b.ID, Collections: b.Collections, Input: in}
		wire, e := json.Marshal(out)
		if e != nil || len(wire) > 65536 {
			return ErrEvidence
		}
		if e = trino.EnrollSummaryJob(ctx, tx, a.namespace, out.ID, out.Binding); e != nil {
			return e
		}
		_, e = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_assembly_steps(namespace,plan,after_cut,job,definition,checksum) VALUES($1,$2,$3,$4,$5,$6)`, a.namespace, plan, after, out.ID, wire, hashString(string(wire)))
		return e
	})
	return out, err
}

func trinoReceiptInteger(r trino.Result, out *int64) bool {
	return len(r.Rows) == 1 && len(r.Rows[0]) == 1 && string(r.Rows[0][0]) != "null" && json.Unmarshal(r.Rows[0][0], out) == nil
}

// CompleteTrinoSummaryAssemblyStep checkpoints both catalog-verified writes in
// one transaction. A failed commit leaves the same job available for replay;
// neither the next append nor full completion can skip an unresolved write.
func (a *Admission) CompleteTrinoSummaryAssemblyStep(ctx context.Context, plan string, after int64, journal *trino.SummaryJournal) (out TrinoSummaryAssembly, err error) {
	if a == nil || a.control == nil || after < 0 || !countSummaryHexDigest(plan) {
		return out, ErrEvidence
	}
	step, err := a.trinoSummaryAssemblyStep(ctx, a.control, plan, after)
	if err != nil {
		return out, err
	}
	if !journal.Matches(a.namespace, step.ID, step.Binding) {
		return out, ErrEvidence
	}
	p, err := a.TrinoSummaryPlan(ctx, plan)
	if err != nil {
		return out, err
	}
	err = journal.WithAssemblyCompleted(ctx, func(tx *sql.Tx, receipts []trino.Result) error {
		outputs, e := trino.SummaryAssemblyOutputs(step.Input, journal, receipts)
		if e != nil {
			return e
		}
		s, e := a.trinoSummaryAdmission(ctx, tx, p.Admission, "FOR SHARE")
		if e != nil {
			return e
		}
		if s.State != "executing" || s.Cleaned != 0 {
			return ErrConflict
		}
		state, e := a.trinoSummaryAssembly(ctx, tx, plan, "FOR UPDATE")
		if e != nil {
			return e
		}
		if state.Cuts >= step.Input.Through {
			out = state
			return nil
		}
		if !p.Planned || state.Complete || state.Cuts != after || step.Input.Through > p.PlannedCuts || step.Collections > p.PlannedSources-state.Sources {
			return ErrConflict
		}
		if after > 0 && (step.Input.Previous == nil || *step.Input.Previous != state.Outputs) {
			return ErrEvidence
		}
		out = TrinoSummaryAssembly{Plan: plan, Cuts: step.Input.Through, Sources: state.Sources + step.Collections, Outputs: outputs, Complete: step.Input.Through == p.PlannedCuts}
		if out.Complete && out.Sources != p.PlannedSources || !out.Complete && out.Sources >= p.PlannedSources {
			return ErrEvidence
		}
		wire, _ := json.Marshal(outputs)
		_, e = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_assemblies SET assembled_cuts=$3,assembled_sources=$4,outputs=$5,complete=$6 WHERE namespace=$1 AND plan=$2`, a.namespace, plan, out.Cuts, out.Sources, wire, out.Complete)
		return e
	})
	return out, err
}
