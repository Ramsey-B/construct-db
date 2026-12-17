package lakerecords

import (
	"context"
	"strings"
	"testing"
)

// Migration-only shape, not a copy of the retired writer DDL or execution
// machinery. A fresh disposable database prevents fixtures altering old data.
// Only columns used by retirement/reporting and historical owner recovery exist.
func countRetirementFixture(t *testing.T) (context.Context, *Admission, FieldValueCut) {
	t.Helper()
	ctx, a, cut := countFreshSchemaFixture(t)
	for _, table := range countRuntimeMutationTables {
		if table == "count_summary_source_sets" || table == "count_summary_source_entries" || table == "count_summary_retired_tables" {
			continue
		}
		_, err := a.control.ExecContext(ctx, `CREATE TABLE lake_admission.`+table+` (
namespace text NOT NULL, id text, tenant text, generation text, token text, owner text,
state text, definition bytea, checksum text, progress bytea, progress_checksum text,
revision bigint DEFAULT 0, build text, inventory text, uri text, identity text,
pin_token text, set_id text, catalog_identity text, lease_until timestamptz,
ready_at timestamptz, dropped int DEFAULT 0, exports_released bool DEFAULT false,
done bool DEFAULT false, cleaned bigint DEFAULT 0, captured bigint DEFAULT 0,
exported bool DEFAULT false, review_pending bool DEFAULT false, obsolete bool DEFAULT false,
reclaimed bool DEFAULT false, settled bool DEFAULT false)`)
		if err != nil {
			t.Fatal(err)
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = installCountRuntimeMutationFences(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return ctx, a, cut
}

func TestCountRuntimeMutationFenceCoverage(t *testing.T) {
	// Frozen migration inventory: changing the live list cannot silently drop a
	// fence merely because the old writer source no longer exists in this tree.
	want := strings.Fields(`count_summary_task_builds count_summary_task_files count_summary_tasks
count_physical_maps count_physical_map_uploads count_task_history count_reduction_plans
count_reduction_maps count_reduction_jobs count_reduction_objects count_physical_map_consumers
count_reduction_reclaim_builds count_reduction_frontiers count_reduction_nodes count_reduction_dependencies
count_regroup_stages count_regroup_inputs count_regroup_nodes count_regroup_dependencies
count_summary_exports count_summary_export_parts count_summary_generations count_summary_generation_builds
count_summary_generation_uses count_summary_generation_retirements count_summary_retired_tables
count_generation_native_objects count_generation_metadata_work count_generation_metadata_objects
count_generation_staging_metadata count_summary_source_sets count_summary_source_entries
count_summary_enrollments count_summary_enrollment_builds count_summary_inventories count_summary_inventory_rows
count_physical_inventories count_physical_inventory_rows count_physical_inventory_consumers`)
	got := map[string]bool{}
	for _, table := range countRuntimeMutationTables {
		if got[table] {
			t.Fatal("duplicate fence", table)
		}
		got[table] = true
	}
	if len(got) != len(want) {
		t.Fatal("migration inventory changed")
	}
	for _, table := range want {
		if !got[table] {
			t.Fatal("missing fence", table)
		}
	}
}
