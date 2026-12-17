package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryCleanupDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_output_cleanup (
 namespace TEXT NOT NULL,admission TEXT NOT NULL,
 phase INTEGER NOT NULL DEFAULT 0 CHECK(phase BETWEEN 0 AND 4),
 after_cut BIGINT NOT NULL DEFAULT -1 CHECK(after_cut>=-1),
 slot INTEGER NOT NULL DEFAULT 0 CHECK(slot BETWEEN 0 AND 2),
 revision BIGINT NOT NULL DEFAULT 0 CHECK(revision>=0),
 table_uuid TEXT NOT NULL DEFAULT '' CHECK(length(table_uuid) IN (0,36)),
 checked BIGINT NOT NULL DEFAULT 0 CHECK(checked>=0),
 PRIMARY KEY(namespace,admission),
 FOREIGN KEY(namespace,admission) REFERENCES lake_admission.trino_summary_admissions(namespace,id)
);`

// TrinoSummaryOutputCleanup is a bounded, restartable cursor, not a file inventory.
// Checked counts private targets now absent from the catalog (including targets
// never created). It does NOT report reclaimed physical bytes.
type TrinoSummaryOutputCleanup struct {
	Phase     int // scope, index, counts, assembly, done
	After     int64
	Slot      int
	Revision  int64
	Checked   int64
	tableUUID string
}

func (a *Admission) trinoSummaryOutputCleanup(ctx context.Context, id string) (s TrinoSummaryOutputCleanup, err error) {
	err = a.control.QueryRowContext(ctx, `SELECT phase,after_cut,slot,revision,table_uuid,checked FROM lake_admission.trino_summary_output_cleanup WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&s.Phase, &s.After, &s.Slot, &s.Revision, &s.tableUUID, &s.Checked)
	return s, err
}

// AdvanceTrinoSummaryOutputCleanup handles at most one private table of a fully
// retired UNPUBLISHED admission. Retirement already proved all jobs quiescent;
// publication and name reuse are permanently fenced. Serving generations cannot
// enter this path. A durable UUID checkpoint precedes catalog mutation, and CAS
// progress survives lost catalog replies or checkpoint commits. No catalog IO
// runs under a control transaction or lock. Parallel retries may target the same
// immutable name; they cannot advance another worker's cursor.
func (a *Admission) AdvanceTrinoSummaryOutputCleanup(ctx context.Context, id string, catalog trino.SummaryOutputCatalog) (s TrinoSummaryOutputCleanup, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) || catalog == nil {
		return s, ErrEvidence
	}
	r, err := a.trinoSummaryRetirement(ctx, a.control, id)
	if err != nil {
		return s, err
	}
	if r.Admission.State != "retired" || r.Phase != 4 || r.Admission.Cleaned != r.Admission.Captured {
		return s, ErrConflict
	}
	return a.advanceTrinoSummaryOwnedCleanup(ctx, r.Admission, catalog)
}

// AdvanceTrinoSummaryPublishedCleanup fences one completed job OR purges one
// scratch table per turn. All jobs (including assembly readers) must quiesce
// before any deletion. Publication, its immutable source metadata and final
// assembled tables remain intact for current and pinned historical readers.
// This does not expire snapshots or retire a serving generation.
func (a *Admission) AdvanceTrinoSummaryPublishedCleanup(ctx context.Context, id string, catalog trino.SummaryOutputCatalog, terminal trino.TerminalQueryLookup) (bool, error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) || catalog == nil {
		return false, ErrEvidence
	}
	s, err := a.TrinoSummaryAdmission(ctx, id)
	if err != nil {
		return false, err
	}
	if s.State != "published" || s.Cleaned != s.Captured {
		return false, ErrConflict
	}
	var plan string
	if err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&plan); err != nil {
		return false, err
	}
	if _, err = a.trinoSummaryPublication(ctx, a.control, plan); err != nil {
		return false, err
	}
	// Published admission state is terminal and closes job enrollment. Reuse
	// the indexed quiescence cursor without invoking unpublished retirement.
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_retirements(namespace,admission) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, id); err != nil {
		return false, err
	}
	r, err := a.trinoSummaryRetirement(ctx, a.control, id)
	if err != nil {
		return false, err
	}
	if r.Phase < 4 {
		_, err = a.advanceTrinoSummaryQuiescence(ctx, id, terminal, true)
		return false, err
	}
	progress, err := a.advanceTrinoSummaryOwnedCleanup(ctx, s, catalog)
	return progress.Phase == 4, err
}

// Authority is checked by the two explicit entry points above. They share
// ownership verification and lost-reply/CAS recovery, not deletion scope.
func (a *Admission) advanceTrinoSummaryOwnedCleanup(ctx context.Context, admission TrinoSummaryAdmission, catalog trino.SummaryOutputCatalog) (s TrinoSummaryOutputCleanup, err error) {
	id := admission.ID
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_output_cleanup(namespace,admission) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, id); err != nil {
		return s, err
	}
	s, err = a.trinoSummaryOutputCleanup(ctx, id)
	if err != nil || s.Phase == 4 {
		return s, err
	}
	out, next, err := a.trinoSummaryCleanupTarget(ctx, admission, s)
	if err != nil {
		return s, err
	}
	if out != nil {
		if s.tableUUID == "" {
			commit, e := catalog.Inspect(ctx, *out)
			if e != nil && !errors.Is(e, trino.ErrSummaryTableAbsent) {
				return s, e
			}
			if e == nil {
				// Save ownership before destructive IO. A failed COMMIT cannot
				// reach Purge. Reload/retry after an ambiguous commit outcome.
				result, e := a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_output_cleanup SET table_uuid=$4,revision=revision+1 WHERE namespace=$1 AND admission=$2 AND revision=$3 AND table_uuid=''`, a.namespace, id, s.Revision, commit.TableUUID)
				if e = trinoCleanupAffected(result, e); e != nil {
					return s, e
				}
				s.tableUUID = commit.TableUUID
				s.Revision++
			}
		}
		if s.tableUUID != "" {
			if err = catalog.Purge(ctx, *out, s.tableUUID); err != nil {
				return s, err
			}
		}
		next.Checked++
	} else if s.tableUUID != "" {
		return s, ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_output_cleanup SET phase=$4,after_cut=$5,slot=$6,table_uuid='',checked=$7,revision=revision+1 WHERE namespace=$1 AND admission=$2 AND revision=$3`, a.namespace, id, s.Revision, next.Phase, next.After, next.Slot, next.Checked)
	if err = trinoCleanupAffected(result, err); err != nil {
		return s, err
	}
	next.Revision, next.tableUUID = s.Revision+1, ""
	return next, nil
}

func trinoCleanupAffected(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}

// Indexed keyset enumeration reads one bounded definition, never all jobs or
// source records. Assembly targets belong to the first CTAS step only; later
// steps append to that pair and have already quiesced before cleanup starts.
func (a *Admission) trinoSummaryCleanupTarget(ctx context.Context, admission TrinoSummaryAdmission, s TrinoSummaryOutputCleanup) (*trino.SummaryOwnedOutput, TrinoSummaryOutputCleanup, error) {
	next := s
	advancePhase := func() { next.Phase++; next.After = -1; next.Slot = 0 }
	// Serving outputs are never scratch, including after replacement. The
	// source reference reads immutable control entries, not scope/index tables.
	if admission.State == "published" && s.Phase == 3 {
		advancePhase()
		return nil, next, nil
	}
	var table trino.TableName
	var job, binding, kind string
	var ordinal int
	if s.Phase == 0 {
		var wire []byte
		err := a.control.QueryRowContext(ctx, `SELECT job,definition FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1 AND admission=$2`, a.namespace, admission.ID).Scan(&job, &wire)
		if errors.Is(err, sql.ErrNoRows) {
			advancePhase()
			return nil, next, nil
		}
		if err != nil {
			return nil, next, err
		}
		var scope TrinoSummaryScopeJob
		if len(wire) > 65536 || json.Unmarshal(wire, &scope) != nil || scope.Version != 1 || scope.ID != job || scope.Input.Namespace != a.namespace || scope.Input.Admission != admission.ID || scope.Input.Tenant != admission.Tenant || scope.Input.SourceRoot != admission.SourceRoot || scope.Input.InputRoot != admission.InputRoot || scope.Input.Count != admission.Expected {
			return nil, next, ErrEvidence
		}
		identity, _ := json.Marshal([]any{"trino-summary-scope-job-v1", scope.Input})
		if job != hashString(string(identity)) {
			return nil, next, ErrEvidence
		}
		binding, err = trino.SummaryScopeBinding(scope.Input, scope.Table)
		if err != nil || binding != scope.Binding || scope.Table.Table != "tss_"+job[:52] {
			return nil, next, ErrEvidence
		}
		table, kind = scope.Table, "scope"
		advancePhase()
	} else {
		var planID string
		err := a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND admission=$2`, a.namespace, admission.ID).Scan(&planID)
		if errors.Is(err, sql.ErrNoRows) {
			advancePhase()
			return nil, next, nil
		}
		if err != nil {
			return nil, next, err
		}
		plan, err := a.trinoSummaryPlan(ctx, a.control, planID, "")
		if err != nil {
			return nil, next, err
		}
		if plan.Admission != admission.ID || !countSummaryHexDigest(planID) {
			return nil, next, ErrEvidence
		}
		switch s.Phase {
		case 1:
			table, kind, job, binding = plan.Table, "index", plan.ID, plan.Binding
			if table.Table != "tsc_"+plan.ID[:52] {
				return nil, next, ErrEvidence
			}
			advancePhase()
		case 2:
			key := s.After
			if s.Slot == 0 {
				err = a.control.QueryRowContext(ctx, `SELECT after_cut FROM lake_admission.trino_summary_batches WHERE namespace=$1 AND plan=$2 AND after_cut>$3 ORDER BY after_cut LIMIT 1`, a.namespace, planID, s.After).Scan(&key)
				if errors.Is(err, sql.ErrNoRows) {
					advancePhase()
					return nil, next, nil
				}
				if err != nil {
					return nil, next, err
				}
			}
			batch, err := a.trinoSummaryBatch(ctx, a.control, planID, key)
			if err != nil {
				return nil, next, err
			}
			if !countSummaryHexDigest(batch.ID) {
				return nil, next, ErrEvidence
			}
			table = []trino.TableName{batch.Stage.Members, batch.Stage.Values, batch.Stage.Fields}[s.Slot]
			kind = []string{"members", "values", "fields"}[s.Slot]
			ordinal = []int{0, 2, 3}[s.Slot]
			if table.Table != []string{"tbm_", "tbv_", "tbf_"}[s.Slot]+batch.ID[:52] {
				return nil, next, ErrEvidence
			}
			job, binding = batch.ID, batch.Binding
			next.After, next.Slot = key, (s.Slot+1)%3
		case 3:
			if s.Slot > 1 {
				return nil, next, ErrEvidence
			}
			step, err := a.trinoSummaryAssemblyStep(ctx, a.control, planID, 0)
			if errors.Is(err, sql.ErrNoRows) {
				advancePhase()
				return nil, next, nil
			}
			if err != nil {
				return nil, next, err
			}
			table, kind, ordinal = step.Input.Targets[s.Slot], []string{"values", "fields"}[s.Slot], s.Slot
			if table.Table != []string{"tav_", "taf_"}[s.Slot]+planID[:52] {
				return nil, next, ErrEvidence
			}
			job, binding = step.ID, step.Binding
			if s.Slot == 1 {
				advancePhase()
			} else {
				next.Slot++
			}
		default:
			return nil, next, ErrEvidence
		}
	}
	if table.Catalog != admission.Catalog || table.Schema != admission.Schema {
		return nil, next, ErrEvidence
	}
	var quiescent bool
	if err := a.control.QueryRowContext(ctx, `SELECT retirement='quiescent' AND binding=$3 FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2`, a.namespace, job, binding).Scan(&quiescent); err != nil {
		return nil, next, err
	}
	if !quiescent {
		return nil, next, ErrConflict
	}
	return &trino.SummaryOwnedOutput{Table: table, Kind: kind, Marker: trino.SummaryOwnerMarker(job, binding, ordinal)}, next, nil
}
