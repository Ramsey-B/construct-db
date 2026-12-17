package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// A row lock, not lease expiry, serializes the final drain decision with every
// old-runtime control mutation. FOR SHARE also rejects stale repeatable-read
// writers after retirement with a serialization failure.
const countRuntimeMutationDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.count_runtime_mutation_fences (
 namespace TEXT PRIMARY KEY, retired BOOLEAN NOT NULL DEFAULT false
);
CREATE OR REPLACE FUNCTION lake_admission.count_runtime_mutation_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE ns text; old_ns text; stopped boolean;
BEGIN
 IF TG_OP='TRUNCATE' THEN
  RAISE EXCEPTION 'count runtime tables require namespace-scoped retirement' USING ERRCODE='55000';
 END IF;
 IF TG_NARGS=0 THEN
  IF TG_OP<>'DELETE' THEN ns=NEW.namespace; END IF;
  IF TG_OP<>'INSERT' THEN old_ns=OLD.namespace; END IF;
 ELSE
  IF TG_OP<>'DELETE' THEN
   EXECUTE format('SELECT namespace FROM lake_admission.%I WHERE id=$1',TG_ARGV[0]) INTO ns USING NEW.build;
  END IF;
  IF TG_OP<>'INSERT' THEN
   EXECUTE format('SELECT namespace FROM lake_admission.%I WHERE id=$1',TG_ARGV[0]) INTO old_ns USING OLD.build;
  END IF;
 END IF;
 IF TG_OP='DELETE' THEN ns=old_ns; END IF;
 IF ns IS NULL OR (TG_OP='UPDATE' AND ns IS DISTINCT FROM old_ns) THEN
  RAISE EXCEPTION 'invalid count runtime namespace mutation' USING ERRCODE='55000';
 END IF;
 INSERT INTO lake_admission.count_runtime_mutation_fences(namespace) VALUES(ns) ON CONFLICT DO NOTHING;
 SELECT retired INTO stopped FROM lake_admission.count_runtime_mutation_fences WHERE namespace=ns FOR SHARE;
 IF stopped THEN
  RAISE EXCEPTION 'count runtime permanently retired for namespace' USING ERRCODE='55000';
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION lake_admission.count_runtime_publication_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE legacy boolean; stopped boolean;
BEGIN
 legacy=COALESCE(NEW.sources->>'version'='2',false);
 IF jsonb_typeof(NEW.sources)='array' AND to_regclass('lake_admission.count_summary_generations') IS NOT NULL THEN
  EXECUTE 'SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_generations WHERE namespace=$1 AND id=$2)'
   INTO legacy USING NEW.namespace,substring(NEW.generation FROM 3);
 END IF;
 IF NOT legacy THEN RETURN NEW; END IF;
 INSERT INTO lake_admission.count_runtime_mutation_fences(namespace) VALUES(NEW.namespace) ON CONFLICT DO NOTHING;
 SELECT retired INTO stopped FROM lake_admission.count_runtime_mutation_fences WHERE namespace=NEW.namespace FOR SHARE;
 IF stopped THEN
  RAISE EXCEPTION 'count runtime permanently retired for namespace' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END $$;`

// Includes immutable source compatibility rows: reads remain available after
// retirement, but an old writer cannot modify their bindings. Shared epoch,
// publication, pin/use, occurrence and Trino tables are deliberately excluded.
var countRuntimeMutationTables = []string{
	"count_summary_task_builds", "count_summary_task_files", "count_summary_tasks",
	"count_physical_maps", "count_physical_map_uploads", "count_task_history",
	"count_reduction_plans", "count_reduction_maps", "count_reduction_jobs",
	"count_reduction_objects", "count_physical_map_consumers", "count_reduction_reclaim_builds",
	"count_reduction_frontiers", "count_reduction_nodes", "count_reduction_dependencies",
	"count_regroup_stages", "count_regroup_inputs", "count_regroup_nodes", "count_regroup_dependencies",
	"count_summary_exports", "count_summary_export_parts",
	"count_summary_generations", "count_summary_generation_builds", "count_summary_generation_uses",
	"count_summary_generation_retirements", "count_summary_retired_tables",
	"count_generation_native_objects", "count_generation_metadata_work", "count_generation_metadata_objects",
	"count_generation_staging_metadata", "count_summary_source_sets", "count_summary_source_entries",
	"count_summary_enrollments", "count_summary_enrollment_builds",
	"count_summary_inventories", "count_summary_inventory_rows", "count_physical_inventories",
	"count_physical_inventory_rows", "count_physical_inventory_consumers",
}

func countRuntimeMutationSchemaFingerprint() string {
	return countRuntimeMutationDDL + fmt.Sprint(countRuntimeMutationTables)
}

// Inline lightweight publications remain supported. Old distributed v1/v2
// publications must share the mutation fence even though serving tables are
// common to all profiles and therefore have no legacy-write trigger.
func (a *Admission) checkRetiredCountPublication(ctx context.Context, tx *sql.Tx, p fieldvalue.CountSummaryProjection) error {
	legacy := p.SourceSet != nil && p.SourceSet.Version == 2
	if p.SourceSet == nil {
		var installed bool
		if err := tx.QueryRowContext(ctx, `SELECT to_regclass('lake_admission.count_summary_generations') IS NOT NULL`).Scan(&installed); err != nil {
			return err
		}
		if installed {
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_generations WHERE namespace=$1 AND id=$2)`, a.namespace, strings.TrimPrefix(p.Generation, "g_")).Scan(&legacy); err != nil {
				return err
			}
		}
	}
	if legacy {
		retired, err := a.lockCountRuntimeMutation(ctx, tx, false)
		if err != nil {
			return err
		}
		if retired {
			return ErrConflict
		}
	}
	return nil
}

func installCountRuntimeMutationFences(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, countRuntimeMutationDDL); err != nil {
		return err
	}
	// Old binaries do not know the Go retirement check. Fence their serving
	// writes too, while allowing lightweight/Trino replacement and all reads.
	if _, err := tx.ExecContext(ctx, `CREATE OR REPLACE TRIGGER count_runtime_publication_guard BEFORE INSERT OR UPDATE ON lake_admission.count_summary_projections FOR EACH ROW EXECUTE FUNCTION lake_admission.count_runtime_publication_guard()`); err != nil {
		return err
	}
	for _, table := range countRuntimeMutationTables {
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, "lake_admission."+table).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			continue
		}
		args := ""
		if table == "count_summary_inventory_rows" {
			args = "'count_summary_inventories'"
		}
		if table == "count_physical_inventory_rows" {
			args = "'count_physical_inventories'"
		}
		// Table identifiers/arguments are only the static list above.
		q := fmt.Sprintf(`CREATE OR REPLACE TRIGGER count_runtime_mutation_guard BEFORE INSERT OR UPDATE OR DELETE ON lake_admission.%s FOR EACH ROW EXECUTE FUNCTION lake_admission.count_runtime_mutation_guard(%s);
CREATE OR REPLACE TRIGGER count_runtime_truncate_guard BEFORE TRUNCATE ON lake_admission.%s FOR EACH STATEMENT EXECUTE FUNCTION lake_admission.count_runtime_mutation_guard();`, table, args, table)
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

func (a *Admission) lockCountRuntimeMutation(ctx context.Context, tx *sql.Tx, exclusive bool) (bool, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.count_runtime_mutation_fences(namespace) VALUES($1) ON CONFLICT DO NOTHING`, a.namespace); err != nil {
		return false, err
	}
	lock := "FOR SHARE"
	if exclusive {
		lock = "FOR UPDATE"
	}
	var retired bool
	err := tx.QueryRowContext(ctx, `SELECT retired FROM lake_admission.count_runtime_mutation_fences WHERE namespace=$1 `+lock, a.namespace).Scan(&retired)
	return retired, err
}

// FinalizeLegacyCountRetirement never cancels work or releases holds. Enrollment
// must already be closed. Under an exclusive mutation fence it checks all durable
// blockers, then makes the fence permanent. Existing v2/pinned metadata stays.
func (a *Admission) FinalizeLegacyCountRetirement(ctx context.Context, limit int) (CountRuntimeRetirementReport, error) {
	if a == nil || a.control == nil || a.namespace == "" || limit < 1 || limit > 128 {
		return CountRuntimeRetirementReport{}, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	defer tx.Rollback()
	if _, err = a.lockCountRuntimeMutation(ctx, tx, true); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	r, err := a.legacyCountRetirementReport(ctx, tx, limit)
	if err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	if !r.EnrollmentClosed || r.HasBlockers {
		return r, ErrConflict
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.count_runtime_mutation_fences SET retired=true WHERE namespace=$1`, a.namespace); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	if err = tx.Commit(); err != nil {
		return CountRuntimeRetirementReport{}, err
	}
	r.Retired = true
	return r, nil
}
