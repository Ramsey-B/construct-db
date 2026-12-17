package lakerecords

import (
	"context"
	"database/sql"
	"errors"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
)

func (h *TrinoSummaryHost) advance(ctx context.Context, claim trinoHostClaim) (bool, error) {
	a := h.c.Admission
	id := claim.ID
	s, err := a.TrinoSummaryAdmission(ctx, id)
	if err != nil {
		return false, err
	}
	// An obsolete source epoch cannot pass publication. Stop before starting
	// another engine stage, rather than build every output only to reject it.
	// This is a scheduling check, not authority: publication still rechecks
	// under its transaction, and retirement still proves every query quiescent
	// before releasing sources or deleting output. Published generations are
	// deliberately excluded; newer input never invalidates their readers.
	if s.State == "capturing" || s.State == "sealed" || s.State == "executing" {
		epoch, e := a.countSourceEpoch(ctx, a.control, s.Tenant, "")
		if e != nil {
			return false, e
		}
		if epoch != s.SourceEpoch {
			if s.State == "executing" {
				_, err = a.beginTrinoSummaryRetirement(ctx, id, &claim)
			} else {
				_, err = a.AbandonTrinoSummaryAdmission(ctx, id, h.c.PageSize)
			}
			return false, err
		}
	}
	switch s.State {
	case "abandoned":
		return true, nil
	case "abandoning":
		s, err = a.AbandonTrinoSummaryAdmission(ctx, id, h.c.PageSize)
		return s.State == "abandoned", err
	case "capturing":
		_, err = a.AdvanceTrinoSummaryAdmission(ctx, id, h.load, h.c.PageSize)
		return false, err
	case "sealed":
		if s.Expected == 0 {
			_, err = a.AbandonTrinoSummaryAdmission(ctx, id, h.c.PageSize)
			return false, err
		}
	case "retiring":
		_, err = a.AdvanceTrinoSummaryRetirement(ctx, id, h.client.RetireTerminal)
		return false, err
	case "retired":
		progress, e := a.AdvanceTrinoSummaryOutputCleanup(ctx, id, h.outputs)
		return progress.Phase == 4, e
	case "published":
		var plan string
		if err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&plan); err != nil {
			return false, err
		}
		s, err = a.ReleaseTrinoSummarySourceHolds(ctx, plan, h.c.PageSize)
		if err != nil || s.Cleaned != s.Captured {
			return false, err
		}
		return a.AdvanceTrinoSummaryPublishedCleanup(ctx, id, h.outputs, h.client.Terminal)
	case "executing":
	default:
		return false, ErrEvidence
	}
	// Completed metadata receipts select the next stage without rereading a
	// tenant-wide source list or reissuing a successful CTAS on each turn.
	scope, err := a.BeginTrinoSummaryScopeJob(ctx, id, h.c.ControlCatalog)
	if err != nil {
		return false, err
	}
	if _, err = a.trinoMetadataReceipt(ctx, a.control, scope.ID); errors.Is(err, ErrConflict) {
		recover, e := trino.RESTSummaryScopeRecovery(h.c.HTTP, h.c.TablesURL, scope.Table)
		if e != nil {
			return false, e
		}
		return false, h.job(ctx, scope.ID, scope.Binding, func(ctx context.Context, j *trino.SummaryJournal) error {
			_, e := trino.StageSummaryScope(ctx, h.client, j, scope.Input, scope.Table, recover)
			return e
		})
	} else if err != nil {
		return false, err
	}
	p, err := a.BeginTrinoSummaryPlan(ctx, id, h.c.PageSize)
	if err != nil {
		return false, err
	}
	if _, err = a.trinoMetadataReceipt(ctx, a.control, p.ID); errors.Is(err, ErrConflict) {
		recover, e := trino.RESTSummaryCutIndexRecovery(h.c.HTTP, h.c.TablesURL, p.Table)
		if e != nil {
			return false, e
		}
		return false, h.job(ctx, p.ID, p.Binding, func(ctx context.Context, j *trino.SummaryJournal) error {
			_, e := trino.StageSummaryCutIndex(ctx, h.client, j, p.Input, p.Table, recover)
			return e
		})
	} else if err != nil {
		return false, err
	}
	if !p.Planned {
		_, err = a.PlanTrinoSummaryBatch(ctx, p.ID, p.PlannedCuts, h.client)
		return false, err
	}
	assembled, err := a.TrinoSummaryAssembly(ctx, p.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if assembled.Complete {
		recover, e := trino.RESTSummaryAssemblyRecovery(h.c.HTTP, h.c.TablesURL, [2]trino.TableName{assembled.Outputs[0].Table, assembled.Outputs[1].Table})
		if e != nil {
			return false, e
		}
		_, err = a.PublishTrinoSummaryAssembly(ctx, p.ID, recover)
		if errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
			// Failed current-source validation, not a query error or timeout,
			// makes this unpublished generation obsolete. Retirement retains
			// source holds until every enrolled operation is proven quiescent.
			_, err = a.beginTrinoSummaryRetirement(ctx, id, &claim)
		}
		return false, err
	}
	step, err := a.trinoSummaryAssemblyStep(ctx, a.control, p.ID, assembled.Cuts)
	if err == nil {
		catalog, e := trino.RESTSummaryAssemblyCatalog(h.c.HTTP, h.c.TablesURL, step.Input)
		if e != nil {
			return false, e
		}
		return false, h.job(ctx, step.ID, step.Binding, func(ctx context.Context, j *trino.SummaryJournal) error {
			receipts, e := trino.StageSummaryAssembly(ctx, h.client, j, step.Input, catalog)
			if e != nil {
				return e
			}
			if e = trino.MaintainSummaryAssemblyHistory(ctx, h.client, j, step.Input, receipts, catalog); e != nil {
				return e
			}
			_, e = a.CompleteTrinoSummaryAssemblyStep(ctx, p.ID, step.Input.After, j)
			return e
		})
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	batch, err := a.trinoSummaryBatch(ctx, a.control, p.ID, assembled.Cuts)
	if err != nil {
		return false, err
	}
	recover, err := trino.RESTSummaryRecovery(h.c.HTTP, h.c.TablesURL, batch.Stage)
	if err != nil {
		return false, err
	}
	return false, h.job(ctx, batch.ID, batch.Binding, func(ctx context.Context, j *trino.SummaryJournal) error {
		client, e := trino.NewJournaledSummaryClient(h.client, j, batch.Input, batch.Stage, batch.SourceProof, recover)
		if e != nil {
			return e
		}
		if _, e = trino.StageCountSummary(ctx, client, batch.Input, batch.Stage, func(string) error { return nil }); e != nil {
			return e
		}
		_, e = a.BeginTrinoSummaryAssemblyStep(ctx, p.ID, batch.After, j, recover)
		return e
	})
}
