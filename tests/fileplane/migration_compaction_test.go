package fileplane

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestComposeMigrationPackCrashChild(t *testing.T) {
	id := os.Getenv("FILEPLANE_MIGRATION_PACK_CRASH_JOB")
	if id == "" {
		t.Skip("fault child only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.domainMigrationStep(ctx, q, id, migrationHooks{compactionQuery: func(_ *migrationJob, stage, step string) error {
		if stage == "raw" && step == "restore" {
			os.Exit(74) // real native commit, before result/candidate checkpoint
		}
		return nil
	}})
	t.Fatal("compaction fault child did not exit", err)
}

func qualifyMigrationPackingRecovery(l *live, id string, mutations []CollectionMutation) {
	t, p, ctx, q := l.t, l.p, l.ctx, l.q
	j, err := p.readMigration(ctx, id)
	l.must(err)
	if j.Compaction == nil {
		t.Fatal("no compaction checkpoint")
	}
	m := j.Compaction.Plan
	if err = p.ReleasePin(ctx, m.Namespace, m.Operation); err == nil {
		t.Fatal("packing protection was releasable before reconciliation")
	}
	pair, err := p.PinRoutedCurrent(ctx, m.Namespace, "pack-history")
	l.must(err)
	defer p.ReleasePin(ctx, m.Namespace, "pack-history")
	var sample CollectionMutation
	for _, mutation := range mutations {
		head, e := p.ReadCollectionHead(ctx, m.Namespace, mutation.key())
		l.must(e)
		if head != nil && !head.Deleted {
			sample = mutation
			break
		}
	}
	if sample.ID == "" {
		t.Fatal("missing historical packing sample")
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestComposeMigrationPackCrashChild$", "-test.v")
	cmd.Env = append(os.Environ(), "FILEPLANE_MIGRATION_PACK_CRASH_JOB="+id)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 74 {
		t.Fatalf("packing child: %v %s", err, out)
	}
	var queryID, location string
	l.must(p.DB.QueryRowContext(ctx, `SELECT query_id FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2 AND stage='raw' AND step='restore' AND NOT done`, m.Namespace, m.Operation).Scan(&queryID))
	l.must(p.DB.QueryRowContext(ctx, `SELECT t.metadata_location FROM public.iceberg_tables t JOIN qualification.file_maintenance_candidates c ON c.alias=t.table_namespace AND c.stage=t.table_name WHERE c.namespace=$1 AND c.operation=$2 AND c.stage='raw'`, m.Namespace, m.Operation).Scan(&location))
	// Even a known submission that has vanished from history cannot be guessed
	// successful. Retain the source batch and historical target pin.
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_migration_rebuild_queries SET query_id='missing-query' WHERE namespace=$1 AND operation=$2 AND stage='raw' AND step='restore'`, m.Namespace, m.Operation)
	l.must(err)
	if _, e := p.DomainMigrationStep(ctx, q, id); !errors.Is(e, ErrMigrationUncertain) {
		t.Fatal("unknown rewrite resubmitted", e)
	}
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_migration_rebuild_queries SET query_id=$3 WHERE namespace=$1 AND operation=$2 AND stage='raw' AND step='restore'`, m.Namespace, m.Operation, queryID)
	l.must(err)
	interrupted := errors.New("after atomic packing publication")
	_, err = p.domainMigrationStep(ctx, q, id, migrationHooks{compactionPublished: func(*migrationJob) error { return interrupted }})
	if !errors.Is(err, interrupted) {
		t.Fatal("packing recovery/publication", err)
	}
	receipt, err := p.RecoverMaintenance(ctx, m.maintenance())
	l.must(err)
	if receipt.RawLocation != location {
		t.Fatal("recovery replaced the committed raw rewrite")
	}
	// No engine is needed after an acknowledged database publication whose
	// response/checkpoint was lost. It must not repack or double-count completion.
	_, err = p.DomainMigrationStep(ctx, nil, id)
	l.must(err)
	a := &PreparedCollectionQuery{namespace: m.Namespace, tenant: sample.Tenant, collection: sample.Collection, pair: pair}
	result, _, _, err := p.hydrateCollectionIDs(ctx, q, a, []string{sample.ID})
	l.must(err)
	if len(result.Rows) != 1 || string(result.Rows[0][1]) != mustJSON(sample.Body) {
		t.Fatal("packing changed historical raw bytes")
	}
	var pending int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2`, m.Namespace, m.Operation).Scan(&pending))
	if pending != 0 {
		t.Fatal("terminal packing query state accumulated")
	}
	l.check("real_process_death_after_raw_rewrite_recovers_same_native_commit_without_resubmission")
	l.check("unknown_rewrite_retains_protection_and_lost_publication_response_recovers_without_engine")
	l.check("historical_target_pin_preserves_exact_raw_bytes_after_packing_and_terminal_query_state_is_removed")
}
