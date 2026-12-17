package lakerecords

import (
	"context"
	"database/sql"
	"time"
)

const countSummaryRetirementDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.count_runtime_enrollment_fences (
 namespace TEXT PRIMARY KEY,
 closed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);`

// CloseLegacyCountEnrollment durably closes new distributed task/generation
// admission. It does not switch execution profiles, stop readers, cancel workers,
// release holds, or certify that the implementation may be deleted. Existing
// attempts must drain through their normal completion/abandonment machinery.
// There is deliberately no automatic timeout or reopening operation.
func (a *Admission) CloseLegacyCountEnrollment(ctx context.Context) error {
	if a == nil || a.control == nil || a.namespace == "" {
		return ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "count-runtime-enrollment/"+a.namespace); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_runtime_enrollment_fences(namespace) VALUES($1) ON CONFLICT DO NOTHING`, a.namespace); err != nil {
		return err
	}
	return tx.Commit()
}

type CountRuntimeRetirementCategory struct {
	Name          string `json:"name"`
	BlocksRemoval bool   `json:"blocks_removal"`
	// Observed is a lower bound when More is true, never a sampled estimate of
	// total work. Identity hashes keep individual entries fixed-size.
	Observed       int      `json:"observed"`
	More           bool     `json:"more"`
	IdentityHashes []string `json:"identity_hashes"`
}

type CountRuntimeRetirementReport struct {
	Namespace        string                           `json:"namespace"`
	ObservedAt       time.Time                        `json:"observed_at"`
	EnrollmentClosed bool                             `json:"enrollment_closed"`
	Retired          bool                             `json:"retired"`
	HasBlockers      bool                             `json:"has_blockers"`
	Categories       []CountRuntimeRetirementCategory `json:"categories"`
}

// Fixed, namespace-indexed control queries only. No bucket listing, raw record
// scan, COUNT(*) over a tenant, or dependence on a worker's lease being alive.
// Conservative blockers may need normal recovery, not forced expiry/deletion.
var countRuntimeRetirementQueries = []struct {
	name, query string
	blocks      bool
}{
	{"active_builds", `SELECT id FROM lake_admission.count_summary_task_builds WHERE namespace=$1 AND state NOT IN ('released','canceled')`, true},
	{"source_holds", `SELECT id FROM lake_admission.count_summary_task_builds WHERE namespace=$1 AND pin_token IS NOT NULL`, true},
	{"inventory_consumers", `SELECT inventory::text||'/'||build FROM lake_admission.count_physical_inventory_consumers WHERE namespace=$1`, true},
	{"map_consumers", `SELECT uri||'/'||build FROM lake_admission.count_physical_map_consumers WHERE namespace=$1`, true},
	{"active_generations", `SELECT id FROM lake_admission.count_summary_generations WHERE namespace=$1 AND state IN ('building','abandoning')`, true},
	{"unfinished_enrollments", `SELECT set_id FROM lake_admission.count_summary_enrollments WHERE namespace=$1 AND (NOT done OR cleaned<captured)`, true},
	{"generation_mutators", `SELECT generation||'/'||token FROM lake_admission.count_summary_generation_uses WHERE namespace=$1`, true},
	{"unresolved_map_attempts", `SELECT build||'/'||id FROM lake_admission.count_summary_tasks WHERE namespace=$1 AND state='leased'`, true},
	{"unresolved_reduce_attempts", `SELECT build||'/'||id FROM lake_admission.count_reduction_jobs WHERE namespace=$1 AND state='leased'`, true},
	{"owned_objects", `SELECT uri FROM lake_admission.count_reduction_objects WHERE namespace=$1 AND state!='settled' AND NOT exported`, true},
	{"native_objects", `SELECT uri FROM lake_admission.count_generation_native_objects WHERE namespace=$1 AND (state!='settled' OR review_pending OR obsolete)`, true},
	{"physical_uploads", `SELECT uri FROM lake_admission.count_physical_map_uploads WHERE namespace=$1 AND NOT reclaimed`, true},
	{"task_history_cleanup", `SELECT build FROM lake_admission.count_task_history WHERE namespace=$1`, true},
	{"reclamation_queue", `SELECT build FROM lake_admission.count_reduction_reclaim_builds WHERE namespace=$1`, true},
	{"generation_cleanup", `SELECT generation FROM lake_admission.count_summary_generation_retirements WHERE namespace=$1 AND (dropped<2 OR NOT exports_released)`, true},
	{"metadata_objects", `SELECT generation||'/'||identity FROM lake_admission.count_generation_metadata_objects WHERE namespace=$1 AND NOT settled`, true},
	// A parked rescan can own LIST/GET/DELETE outside a transaction even with
	// no currently enumerated object rows. A timer is not proof it has drained.
	{"metadata_discovery_queue", `SELECT generation FROM lake_admission.count_generation_metadata_work WHERE namespace=$1`, true},
	{"retained_exports", `SELECT uri FROM lake_admission.count_reduction_objects WHERE namespace=$1 AND exported AND state!='settled'`, false},
	{"retained_v2_serving", `SELECT tenant FROM lake_admission.count_summary_projections WHERE namespace=$1 AND sources->>'version'='2'`, false},
	{"retained_v2_pins", `SELECT token FROM lake_admission.count_summary_projection_pins WHERE namespace=$1 AND source_set_version=2`, false},
}

// LegacyCountRetirementReport is a read-only, consistent observation, not a
// final deletion authorization. Only FinalizeLegacyCountRetirement makes the
// drain decision under the exclusive mutation fence.
// The cap is per category; More explicitly reports truncation (no false zero).
// Output/memory are bounded, not total PostgreSQL scan cost: a slow namespace
// fails with the ten-second deadline rather than being reported as drained.
func (a *Admission) LegacyCountRetirementReport(ctx context.Context, limit int) (CountRuntimeRetirementReport, error) {
	var out CountRuntimeRetirementReport
	if a == nil || a.control == nil || a.namespace == "" || limit < 1 || limit > 128 {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	out, err = a.legacyCountRetirementReport(ctx, tx, limit)
	if err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	if err = tx.Commit(); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	return out, nil
}

func (a *Admission) legacyCountRetirementReport(ctx context.Context, tx *sql.Tx, limit int) (CountRuntimeRetirementReport, error) {
	var out CountRuntimeRetirementReport
	out.Namespace = a.namespace
	if err := tx.QueryRowContext(ctx, `SELECT transaction_timestamp(),EXISTS(SELECT 1 FROM lake_admission.count_runtime_enrollment_fences WHERE namespace=$1),COALESCE((SELECT retired FROM lake_admission.count_runtime_mutation_fences WHERE namespace=$1),false)`, a.namespace).Scan(&out.ObservedAt, &out.EnrollmentClosed, &out.Retired); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('lake_admission.count_summary_task_builds') IS NOT NULL`).Scan(&installed); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	for _, q := range countRuntimeRetirementQueries {
		if !installed && (q.blocks || q.name == "retained_exports") {
			out.Categories = append(out.Categories, CountRuntimeRetirementCategory{Name: q.name, BlocksRemoval: q.blocks, IdentityHashes: []string{}})
			continue
		}
		rows, e := tx.QueryContext(ctx, q.query+` LIMIT $2`, a.namespace, limit+1)
		if e != nil {
			return CountRuntimeRetirementReport{}, e
		}
		c := CountRuntimeRetirementCategory{Name: q.name, BlocksRemoval: q.blocks, IdentityHashes: []string{}}
		for rows.Next() {
			var id string
			if e = rows.Scan(&id); e != nil {
				rows.Close()
				return CountRuntimeRetirementReport{}, e
			}
			c.Observed++
			if len(c.IdentityHashes) < limit {
				c.IdentityHashes = append(c.IdentityHashes, hashString(id))
			} else {
				c.More = true
			}
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return CountRuntimeRetirementReport{}, e
		}
		out.HasBlockers = out.HasBlockers || q.blocks && c.Observed > 0
		out.Categories = append(out.Categories, c)
	}
	return out, nil
}
