package fileplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

func TestRetentionSelectionBounds(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	meta, err := table.NewMetadata(schema("raw"), &spec, table.UnsortedSortOrder, "s3://unit/table", iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	base := "s3://unit/table/metadata/00009-12345678-1234-1234-1234-123456789abc.metadata.json"
	location, err := retentionLocation(meta, base)
	if err != nil || !strings.HasPrefix(path.Base(location), "00010-") {
		t.Fatalf("numeric metadata version: %s %v", location, err)
	}
	for _, invalid := range []string{"retention-12345678-1234-1234-1234-123456789abc.metadata.json", "2147483647-12345678-1234-1234-1234-123456789abc.metadata.json", "00001-invalid.metadata.json"} {
		if _, err := retentionLocation(meta, invalid); err == nil {
			t.Fatalf("invalid metadata version accepted: %s", invalid)
		}
	}
	parent := int64(1)
	at := meta.LastUpdatedMillis() + 1
	meta, err = table.UpdateTableMetadata(meta, []table.Update{
		table.NewAddSnapshotUpdate(&table.Snapshot{SnapshotID: 1, SequenceNumber: 1, TimestampMs: at, ManifestList: "s3://unit/one.avro", Summary: &table.Summary{Operation: table.OpAppend}}),
		table.NewAddSnapshotUpdate(&table.Snapshot{SnapshotID: 2, ParentSnapshotID: &parent, SequenceNumber: 2, TimestampMs: at + 1, ManifestList: "s3://unit/two.avro", Summary: &table.Summary{Operation: table.OpAppend}}),
		table.NewSetSnapshotRefUpdate("main", 2, table.BranchRef, 0, 0, 0),
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	protected := map[int64]bool{}
	for _, s := range meta.Snapshots() {
		protected[s.SnapshotID] = true
	}
	removed, err := retentionRemove(meta, protected, 1)
	if err != nil || len(removed) != 0 {
		t.Fatal("protected snapshot selected", err)
	}
	removed, err = retentionRemove(meta, nil, 1)
	if err != nil || len(removed) != 1 || removed[0] != 1 {
		t.Fatal("unprotected history not selected", removed, err)
	}
	if _, err = retentionRemove(meta, map[int64]bool{999: true}, 1); err == nil {
		t.Fatal("missing protection root accepted")
	}
	for _, keep := range []int{0, 9} {
		if _, err = retentionRemove(meta, nil, keep); err == nil {
			t.Fatal("invalid retention policy accepted")
		}
	}
	for i := int64(0); i < 40; i++ {
		protected[i] = true
	}
	if _, err = retentionRemove(meta, protected, 2); err == nil {
		t.Fatal("protection overflow accepted")
	}
}

func TestComposeLifecycle(t *testing.T) {
	if os.Getenv("FILEPLANE_LIFECYCLE") != "1" {
		t.Skip("explicit lifecycle qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	cycles := 20
	rebuild := os.Getenv("FILEPLANE_LIFECYCLE_REBUILD") == "1"
	if value := os.Getenv("FILEPLANE_LIFECYCLE_CYCLES"); value != "" {
		var err error
		cycles, err = strconv.Atoi(value)
		if err != nil || cycles < 20 || cycles > 100 {
			t.Fatal("lifecycle cycles must be between 20 and 100")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	c, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: c}
	report := map[string]any{"profile": "lifecycle", "cycles_requested": cycles, "scale_qualified": false, "physical_reclamation": false, "automatic_maintenance": false}
	report["bounded_partition_rebuild"] = rebuild
	var rebuilds []map[string]any
	var samples []map[string]any
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		report["samples"] = samples
		report["partition_rebuilds"] = rebuilds
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
	seed := []Mutation{{"target", "changing", 1, soakBody(0, "changing", "owner", 3), false}, {"target", "stable", 1, soakBody(0, "stable", "owner", 2), false}, {"other", "changing", 1, soakBody(0, "other", "owner", 1), false}}
	state := map[key]Mutation{}
	applyState(state, Plan{Mutations: seed})
	initial := map[key]Mutation{}
	applyState(initial, Plan{Mutations: seed})
	bases := map[string]string{}
	snapshots := map[string]int64{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": "false", "write.metadata.previous-versions-max": "4", "write.metadata.delete-after-commit.enabled": "false", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
		l.must(err)
		tbl, err = maintenanceAppend(ctx, tbl, stage, seed, false)
		l.must(err)
		bases[stage] = tbl.MetadataLocation()
		snapshots[stage] = tbl.CurrentSnapshot().SnapshotID
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location,raw_snapshot,items_snapshot) VALUES($1,1,$2,$3,$4,$5)`, ns, bases["raw"], bases["items"], snapshots["raw"], snapshots["items"])
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	pin, err := p.PinCurrent(ctx, ns, "long-reader")
	l.must(err)
	pinnedState := initial
	currentBases := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		for _, stage := range []string{"raw", "items"} {
			tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			out[stage] = tbl.MetadataLocation()
		}
		return out
	}
	// Simulate an intent whose writer/outcome is not yet known. It must remain
	// a protection root, and it must not be declared closed by a timeout.
	unknown := Plan{ns, "unknown-outcome", bases, []Mutation{{"target", "unknown", 2, soakBody(0, "unknown", "owner", 1), false}}}
	digest, err := unknown.digest()
	l.must(err)
	for _, stage := range []string{"raw", "items"} {
		l.must(p.intent(ctx, unknown, stage, 1, digest))
	}
	if _, err = p.CloseLifecycleOperation(ctx, ns, unknown.Operation, 1); err == nil {
		t.Fatal("unknown outcome closed")
	}
	l.check("unknown_outcome_cannot_close")
	retired := 0
	var firstRetention MaintenancePlan
	var firstPublication MaintenancePublication
	for cycle := 1; cycle <= cycles; cycle++ {
		t.Logf("LIFECYCLE_PROGRESS cycle=%d", cycle)
		changes := []Mutation{{"target", "changing", int64(cycle + 1), soakBody(cycle, "changing", "owner", cycle%4), false}}
		if cycle%2 == 0 {
			changes = append(changes, Mutation{"target", "optional", int64(cycle), "", true})
		} else {
			changes = append(changes, Mutation{"target", "optional", int64(cycle), soakBody(cycle, "optional", "owner", 1), false})
		}
		ingest := Plan{ns, fmt.Sprintf("ingest-%d", cycle), currentBases(), changes}
		for _, stage := range []string{"raw", "items"} {
			l.commitAndClose(l.prepare(ingest, stage, 1))
		}
		l.must(p.Publish(ctx, ingest, 1))
		applyState(state, ingest)
		_, err = p.CloseLifecycleOperation(ctx, ns, ingest.Operation, 1)
		l.must(err)
		m := MaintenancePlan{ns, fmt.Sprintf("compact-%d", cycle), "target", currentBases()}
		l.must(p.StageMaintenance(ctx, c, m, 1))
		if cycle == 1 {
			if _, err = p.CloseLifecycleOperation(ctx, ns, m.Operation, 1); err == nil {
				t.Fatal("staged but unpublished candidate closed")
			}
			l.check("staged_candidate_not_retired")
		}
		l.must(p.AdoptMaintenance(ctx, m, 1))
		n, err := p.CloseLifecycleOperation(ctx, ns, m.Operation, 1)
		l.must(err)
		if n != 2 {
			t.Fatal("both private aliases must retire")
		}
		retired += n
		if rebuild {
			rm := MaintenancePlan{ns, fmt.Sprintf("rebuild-%d", cycle), "target", currentBases()}
			inventories := map[string]PartitionInventory{}
			needs := false
			for _, stage := range []string{"raw", "items"} {
				inventory, err := p.PartitionInventory(ctx, rm, stage)
				l.must(err)
				inventories[stage] = inventory
				needs = needs || inventory.Deletes > 0
			}
			if needs {
				var hook func() error
				if len(rebuilds) == 0 {
					hook = func() error {
						l.oracle(ns, state)
						if p.AdoptPartitionRebuild(ctx, rm, 1) == nil {
							t.Fatal("partial partition rebuild adopted")
						}
						if _, err := p.CloseLifecycleOperation(ctx, ns, rm.Operation, 1); err == nil {
							t.Fatal("partial partition rebuild retired")
						}
						return nil
					}
				}
				l.must(p.stagePartitionRebuild(ctx, c, rm, 1, hook))
				changed := rm
				changed.Tenant = "other"
				if p.AdoptPartitionRebuild(ctx, changed, 1) == nil {
					t.Fatal("changed rebuild scope adopted")
				}
				l.must(p.AdoptPartitionRebuild(ctx, rm, 1))
				nn, err := p.CloseLifecycleOperation(ctx, ns, rm.Operation, 1)
				l.must(err)
				if nn != 2 {
					t.Fatal("rebuild aliases not retired")
				}
				retired += nn
				rebuilds = append(rebuilds, map[string]any{"cycle": cycle, "before": inventories})
				rm.Base = currentBases()
				for _, stage := range []string{"raw", "items"} {
					after, err := p.PartitionInventory(ctx, rm, stage)
					l.must(err)
					if after.Deletes != 0 {
						t.Fatal("partition rebuild left current delete references")
					}
				}
			}
		}
		if cycle == 1 {
			if p.AdoptMaintenance(ctx, m, 1) == nil {
				t.Fatal("closed candidate replay accepted")
			}
			if _, err = p.Prepare(ctx, ingest, "raw", 1); err == nil {
				t.Fatal("closed ingest replay accepted")
			}
			l.check("closed_operations_cannot_reopen")
		}
		rp := MaintenancePlan{ns, fmt.Sprintf("retain-%d", cycle), "history", currentBases()}
		prepared, err := p.PrepareRetention(ctx, rp, 1, 2)
		l.must(err)
		if cycle == 1 {
			_, err = p.PinCurrent(ctx, ns, "race-reader")
			l.must(err)
			if err := p.CommitRetention(ctx, prepared); !errors.Is(err, ErrRetentionProtectionChanged) {
				t.Fatalf("stale protection generation: want precommit conflict, got %v", err)
			}
			l.must(p.ReleasePin(ctx, ns, "race-reader"))
			prepared, err = p.PrepareRetention(ctx, rp, 1, 2)
			l.must(err)
			l.check("reader_arrival_invalidates_prepared_expiration")
		}
		l.must(p.CommitRetention(ctx, prepared))
		recovered, err := p.RecoverRetention(ctx, rp, 2)
		l.must(err)
		if recovered.RawLocation != prepared.Candidates["raw"].Location || recovered.ItemsLocation != prepared.Candidates["items"].Location || recovered.RawSnapshot != prepared.Candidates["raw"].Snapshot || recovered.ItemsSnapshot != prepared.Candidates["items"].Snapshot {
			t.Fatal("retention receipt mismatch")
		}
		if _, err := p.RecoverRetention(ctx, rp, 1); err == nil {
			t.Fatal("changed retention policy recovered")
		}
		if cycle == 1 {
			firstRetention, firstPublication = rp, recovered
		}
		_, err = p.CloseLifecycleOperation(ctx, ns, rp.Operation, 1)
		l.must(err)
		l.oracle(ns, state)
		maintenanceExact(l, ns, "raw", pin.RawSnapshot, pinnedState)
		maintenanceExact(l, ns, "items", pin.ItemsSnapshot, pinnedState)
		sample := map[string]any{"cycle": cycle, "retired_aliases": n, "removed": prepared.Removed, "retained": prepared.Retained}
		for _, stage := range []string{"raw", "items"} {
			tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			fs, err := tbl.FS(ctx)
			l.must(err)
			f, err := fs.Open(tbl.MetadataLocation())
			l.must(err)
			stat, err := f.Stat()
			f.Close()
			l.must(err)
			logs := 0
			for range tbl.Metadata().PreviousFiles() {
				logs++
			}
			manifests, err := tbl.CurrentSnapshot().Manifests(fs)
			l.must(err)
			sample[stage] = map[string]any{"snapshots": len(tbl.Metadata().Snapshots()), "previous_metadata_entries": logs, "metadata_bytes": stat.Size(), "current_manifests": len(manifests)}
			if len(tbl.Metadata().Snapshots()) > 4 || logs > 4 || stat.Size() > 16384 || len(manifests) > 12 {
				report["limit_failure"] = map[string]any{"cycle": cycle, "stage": stage, "observed": sample[stage]}
				t.Fatalf("metadata/history budget exceeded at cycle %d stage %s: %v", cycle, stage, sample[stage])
			}
		}
		var aliases int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM public.iceberg_tables t JOIN qualification.file_maintenance_candidates c ON c.alias=t.table_namespace AND c.stage=t.table_name WHERE t.catalog_name='distributed' AND c.namespace=$1`, ns).Scan(&aliases))
		if aliases != 0 {
			t.Fatal("terminal aliases accumulated")
		}
		sample["live_aliases"] = aliases
		var connections int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user`).Scan(&connections))
		sample["database_connections"] = connections
		if connections > 16 {
			t.Fatal("lifecycle connection budget exceeded", connections)
		}
		samples = append(samples, sample)
		if cycle == 1 {
			// Give the reader a different root from the unresolved intent so
			// each protection is independently necessary in later cycles.
			l.must(p.ReleasePin(ctx, ns, "long-reader"))
			pin, err = p.PinCurrent(ctx, ns, "long-reader")
			l.must(err)
			pinnedState = map[key]Mutation{}
			for k, v := range state {
				pinnedState[k] = v
			}
		}
	}
	l.check("repeated_ingest_compact_expire_cycles_exact_with_pinned_reader")
	recovered, err := p.RecoverRetention(ctx, firstRetention, 2)
	l.must(err)
	if recovered != firstPublication {
		t.Fatal("old retention receipt changed after later publication")
	}
	l.check("retention_recovery_is_operation_and_policy_bound")
	l.must(p.ReleasePin(ctx, ns, "long-reader"))
	// The unknown operation independently protects the initial snapshot after
	// reader release. Do not erase its intent to shrink the retention graph.
	rp := MaintenancePlan{ns, "retain-after-release", "history", currentBases()}
	prepared, err := p.PrepareRetention(ctx, rp, 1, 2)
	l.must(err)
	l.must(p.CommitRetention(ctx, prepared))
	_, err = p.CloseLifecycleOperation(ctx, ns, rp.Operation, 1)
	l.must(err)
	maintenanceExact(l, ns, "raw", snapshots["raw"], initial)
	maintenanceExact(l, ns, "items", snapshots["items"], initial)
	l.check("unresolved_intent_keeps_history_after_reader_release")
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
		l.must(err)
		released := pin.RawSnapshot
		if stage == "items" {
			released = pin.ItemsSnapshot
		}
		if tbl.Metadata().SnapshotByID(released) != nil {
			t.Fatal("released reader history did not expire")
		}
	}
	l.check("released_reader_snapshot_expires")
	report["aliases_retired"] = retired
	report["cycles_completed"] = len(samples)
	report["logical_retention_qualified"] = true
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}
