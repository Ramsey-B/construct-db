package lakerecords

import (
	"context"
	"database/sql"
	"errors"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryRetirementDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_retirements (
 namespace TEXT NOT NULL,admission TEXT NOT NULL,
 phase INTEGER NOT NULL DEFAULT 0 CHECK(phase BETWEEN 0 AND 4),
 after_cut BIGINT NOT NULL DEFAULT -1 CHECK(after_cut>=-1),
 PRIMARY KEY(namespace,admission),
 FOREIGN KEY(namespace,admission) REFERENCES lake_admission.trino_summary_admissions(namespace,id)
);`

// The cursor is also used to quiesce completed published jobs. In that case the
// admission stays published: only execution is fenced, never serving authority.
type TrinoSummaryRetirement struct {
	Admission TrinoSummaryAdmission
	Phase     int // scope, index, counts, assembly, quiescent/source release
	After     int64
}

func (a *Admission) trinoSummaryRetirement(ctx context.Context, q countSourceRowQuery, id string) (out TrinoSummaryRetirement, err error) {
	out.Admission, err = a.trinoSummaryAdmission(ctx, q, id, "")
	if err != nil {
		return out, err
	}
	err = q.QueryRowContext(ctx, `SELECT phase,after_cut FROM lake_admission.trino_summary_retirements WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&out.Phase, &out.After)
	return out, err
}

// BeginTrinoSummaryRetirement closes enrollment/publication for an unpublished
// admission. It does not release a hold or assume old workers/queries stopped.
func (a *Admission) BeginTrinoSummaryRetirement(ctx context.Context, id string) (out TrinoSummaryRetirement, err error) {
	return a.beginTrinoSummaryRetirement(ctx, id, nil)
}

func (a *Admission) beginTrinoSummaryRetirement(ctx context.Context, id string, host *trinoHostClaim) (out TrinoSummaryRetirement, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) {
		return out, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	s, err := a.trinoSummaryAdmission(ctx, tx, id, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if host != nil {
		var owned bool
		if err = tx.QueryRowContext(ctx, `SELECT host_fence=$3 AND host_lease_until>clock_timestamp() AND NOT host_done FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, id, host.Fence).Scan(&owned); err != nil {
			return out, err
		}
		if host.ID != id || !owned {
			return out, ErrConflict
		}
	}
	if s.State != "executing" && s.State != "retiring" && s.State != "retired" {
		return out, ErrConflict
	}
	if s.State == "executing" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_retirements(namespace,admission) VALUES($1,$2)`, a.namespace, id); err != nil {
			return out, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='retiring' WHERE namespace=$1 AND id=$2`, a.namespace, id); err != nil {
			return out, err
		}
	}
	out, err = a.trinoSummaryRetirement(ctx, tx, id)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// AdvanceTrinoSummaryRetirement checks one job (at most six operations), or
// drains at most 128 source holds. Each indexed stage resumes from its cursor;
// no whole-generation job/source vector is reconstructed. Terminal IO occurs
// outside transactions. Output tables remain quarantined, never deleted here.
func (a *Admission) AdvanceTrinoSummaryRetirement(ctx context.Context, id string, terminal trino.TerminalQueryLookup) (out TrinoSummaryRetirement, err error) {
	return a.advanceTrinoSummaryQuiescence(ctx, id, terminal, false)
}

func (a *Admission) advanceTrinoSummaryQuiescence(ctx context.Context, id string, terminal trino.TerminalQueryLookup, published bool) (out TrinoSummaryRetirement, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(id) {
		return out, ErrEvidence
	}
	out, err = a.trinoSummaryRetirement(ctx, a.control, id)
	if err != nil {
		return out, err
	}
	if !published && out.Admission.State == "retired" {
		return out, nil
	}
	wantState := "retiring"
	if published {
		wantState = "published"
	}
	if out.Admission.State != wantState {
		return out, ErrConflict
	}
	if published && out.Phase == 4 {
		return out, nil
	}
	var job string
	key := int64(-1)
	if out.Phase < 4 {
		switch out.Phase {
		case 0:
			err = a.control.QueryRowContext(ctx, `SELECT job FROM lake_admission.trino_summary_scope_jobs WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&job)
		case 1:
			err = a.control.QueryRowContext(ctx, `SELECT id FROM lake_admission.trino_summary_plans WHERE namespace=$1 AND admission=$2`, a.namespace, id).Scan(&job)
		case 2:
			err = a.control.QueryRowContext(ctx, `SELECT b.job,b.after_cut FROM lake_admission.trino_summary_batches b JOIN lake_admission.trino_summary_plans p ON p.namespace=b.namespace AND p.id=b.plan WHERE p.namespace=$1 AND p.admission=$2 AND b.after_cut>$3 ORDER BY b.after_cut LIMIT 1`, a.namespace, id, out.After).Scan(&job, &key)
		case 3:
			err = a.control.QueryRowContext(ctx, `SELECT b.job,b.after_cut FROM lake_admission.trino_summary_assembly_steps b JOIN lake_admission.trino_summary_plans p ON p.namespace=b.namespace AND p.id=b.plan WHERE p.namespace=$1 AND p.admission=$2 AND b.after_cut>$3 ORDER BY b.after_cut LIMIT 1`, a.namespace, id, out.After).Scan(&job, &key)
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return out, err
		}
		if errors.Is(err, sql.ErrNoRows) {
			job = ""
		}
		if job != "" {
			if err = trino.QuiesceSummaryJob(ctx, a.control, a.namespace, job, terminal); err != nil {
				return out, err
			}
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	s, err := a.trinoSummaryAdmission(ctx, tx, id, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	current, err := a.trinoSummaryRetirement(ctx, tx, id)
	if err != nil {
		return out, err
	}
	if s.State != wantState || current.Phase != out.Phase || current.After != out.After {
		return current, ErrConflict
	}
	if job != "" {
		var quiescent bool
		if err = tx.QueryRowContext(ctx, `SELECT retirement='quiescent' FROM lake_admission.trino_summary_jobs WHERE namespace=$1 AND id=$2`, a.namespace, job).Scan(&quiescent); err != nil {
			return out, err
		}
		if !quiescent {
			return out, ErrConflict
		}
	}
	if out.Phase == 4 {
		s, err = a.releaseTrinoSummaryHolds(ctx, tx, s, 128)
		if err != nil {
			return out, err
		}
		if s.Cleaned == s.Captured {
			if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='retired' WHERE namespace=$1 AND id=$2`, a.namespace, id); err != nil {
				return out, err
			}
			s.State = "retired"
		}
	} else {
		if out.Phase < 2 || job == "" {
			out.Phase++
			out.After = -1
		} else {
			out.After = key
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_retirements SET phase=$3,after_cut=$4 WHERE namespace=$1 AND admission=$2`, a.namespace, id, out.Phase, out.After); err != nil {
			return out, err
		}
	}
	out.Admission = s
	return out, tx.Commit()
}
