package fileplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"jsonstorage/internal/execution/trino"
)

func TestPartitionManifestBounds(t *testing.T) {
	lo, hi := []byte("other"), []byte("other")
	m := iceberg.NewManifestFile(2, "unit", 1, 0, 1).Partitions([]iceberg.FieldSummary{{LowerBound: &lo, UpperBound: &hi}}).Build()
	if partitionManifestMayMatch(m, "target") {
		t.Fatal("unrelated manifest not pruned")
	}
	if !partitionManifestMayMatch(m, "other") {
		t.Fatal("boundary excluded")
	}
	unknown := iceberg.NewManifestFile(2, "unit", 1, 0, 1).Build()
	if !partitionManifestMayMatch(unknown, "target") {
		t.Fatal("unknown bounds excluded")
	}
	p := MaintenancePlan{"fp_1", "op", "target", map[string]string{"raw": "s3://distributed-probe/warehouse/fp_1.db/raw/metadata/base.metadata.json", "items": "s3://distributed-probe/warehouse/fp_1.db/items/metadata/base.metadata.json"}}
	ordinary, _ := p.digest()
	rebuild, err := partitionRebuildDigest(p)
	if err != nil || rebuild == ordinary {
		t.Fatal("maintenance protocols not separated")
	}
	p.Tenant = "other"
	changed, _ := partitionRebuildDigest(p)
	if changed == rebuild {
		t.Fatal("rebuild scope not bound")
	}
}

func TestComposePartitionRebuildGrowth(t *testing.T) {
	if os.Getenv("FILEPLANE_PARTITION_REBUILD") != "1" {
		t.Skip("explicit partition rebuild qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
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
	l := &live{t: t, ctx: ctx, p: p, q: q}
	report := map[string]any{"profile": "partition-rebuild-growth", "scale_qualified": false, "physical_reclamation": false, "automatic_maintenance": false, "bounded_prepare_gate_passed": true}
	var cases []map[string]any
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["cases"] = cases
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	for _, unrelated := range []int{1, 16, 128} {
		ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
		report["namespace"] = ns
		t.Logf("REBUILD_GROWTH unrelated=%d", unrelated)
		l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
		seed := []Mutation{{"target", "stable", 1, soakBody(0, "stable", "owner", 2), false}}
		// The ghost's equality delete matches no old data, and its array is empty.
		// Unlike ordinary scan task deletes it MUST still appear in the inventory.
		ghost := []Mutation{{"target", "ghost", 2, soakBody(1, "ghost", "owner", 0), false}}
		state := map[key]Mutation{}
		applyState(state, Plan{Mutations: seed})
		applyState(state, Plan{Mutations: ghost})
		bases := map[string]string{}
		snapshots := map[string]int64{}
		for _, stage := range []string{"raw", "items"} {
			tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": "false", "write.metadata.previous-versions-max": "4", "write.metadata.delete-after-commit.enabled": "false", "write.parquet.compression-codec": "zstd"}))
			l.must(err)
			tbl, err = maintenanceAppend(ctx, tbl, stage, seed, false)
			l.must(err)
			for i := 0; i < unrelated; i++ {
				other := Mutation{fmt.Sprintf("other-%03d", i), "stable", 1, soakBody(i, "other", "owner", 1), false}
				state[key{other.Tenant, other.ID}] = other
				tbl, err = maintenanceAppend(ctx, tbl, stage, []Mutation{other}, false)
				l.must(err)
			}
			tbl, err = maintenanceAppend(ctx, tbl, stage, ghost, true)
			l.must(err)
			bases[stage] = tbl.MetadataLocation()
			snapshots[stage] = tbl.CurrentSnapshot().SnapshotID
		}
		_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location,raw_snapshot,items_snapshot) VALUES($1,1,$2,$3,$4,$5)`, ns, bases["raw"], bases["items"], snapshots["raw"], snapshots["items"])
		l.must(err)
		l.must(p.EnableLifecycle(ctx, ns))
		m := MaintenancePlan{ns, "rebuild", "target", bases}
		before := map[string]PartitionInventory{}
		for _, stage := range []string{"raw", "items"} {
			inventory, err := p.PartitionInventory(ctx, m, stage)
			l.must(err)
			before[stage] = inventory
			if inventory.Deletes != 1 {
				t.Fatal("dangling delete not inventoried")
			}
		}
		trace, err := startObjectTrace(ctx, os.Getenv("FILEPLANE_S3"))
		l.must(err)
		t.Cleanup(trace.close)
		l.must(trace.barrier(ctx))
		l.must(p.StagePartitionRebuild(ctx, q, m, 1))
		l.must(trace.barrier(ctx))
		entry := map[string]any{"unrelated_partitions": unrelated, "namespace": ns}
		cases = append(cases, entry)
		for _, stage := range []string{"raw", "items"} {
			allowed := map[string]bool{}
			for path := range before[stage].Paths {
				if strings.HasSuffix(path, ".parquet") {
					allowed["/"+strings.TrimPrefix(path, "s3://")] = true
				}
			}
			observed, err := trace.evidence("/distributed-probe/warehouse/"+ns+".db/"+stage+"/", allowed)
			l.must(err)
			outside := 0
			for _, obj := range observed["objects"].(map[string]*traceObject) {
				if (obj.Method == "GET" || obj.Method == "HEAD") && strings.HasSuffix(obj.Path, ".avro") && !strings.Contains(obj.Path, "/snap-") && !before[stage].Paths["s3:/"+obj.Path] {
					outside += obj.Requests
				}
			}
			entry[stage] = map[string]any{"inventory": before[stage], "trace": observed, "unrelated_manifest_reads": outside}
			if outside != 0 {
				t.Fatal("rebuild read unrelated manifest entries")
			}
			if observed["metadata_read_requests"].(int) > 32 || observed["metadata_response_bytes"].(int64) > 1<<20 {
				report["bounded_prepare_gate_passed"] = false
			}
		}
		trace.close()
		// Fault checks run after the measured cold path, so they cannot warm
		// only the smallest growth case's engine/object caches.
		if unrelated == 1 {
			failed := m
			failed.Operation = "interrupted-after-clear"
			injected := errors.New("injected after clear")
			if err := p.stagePartitionRebuild(ctx, q, failed, 1, func() error { return injected }); !errors.Is(err, injected) {
				t.Fatal("clear fault not reached", err)
			}
			l.oracle(ns, state)
			if p.AdoptPartitionRebuild(ctx, failed, 1) == nil {
				t.Fatal("failed stage adopted")
			}
			if p.StagePartitionRebuild(ctx, q, failed, 1) == nil {
				t.Fatal("ambiguous attempt replayed")
			}
			if _, err := p.CloseLifecycleOperation(ctx, ns, failed.Operation, 1); err == nil {
				t.Fatal("failed writer closed")
			}
			l.check("interrupted_partition_clear_unpublished_unreplayed_unretired")
		}
		l.oracle(ns, state)
		if p.AdoptPartitionRebuild(ctx, m, 2) == nil {
			t.Fatal("wrong owner adopted rebuild")
		}
		changed := m
		changed.Tenant = "other"
		if p.AdoptPartitionRebuild(ctx, changed, 1) == nil {
			t.Fatal("changed scope adopted rebuild")
		}
		l.must(p.AdoptPartitionRebuild(ctx, m, 1))
		l.oracle(ns, state)
		publication, err := p.RecoverPartitionRebuild(ctx, m)
		l.must(err)
		n, err := p.CloseLifecycleOperation(ctx, ns, m.Operation, 1)
		l.must(err)
		if n != 2 {
			t.Fatal("rebuild aliases not retired")
		}
		for _, stage := range []string{"raw", "items"} {
			maintenanceExact(l, ns, stage, snapshots[stage], state)
			tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			after := m
			after.Base = map[string]string{"raw": publication.RawLocation, "items": publication.ItemsLocation}
			inventory, err := p.PartitionInventory(ctx, after, stage)
			l.must(err)
			if inventory.Deletes != 0 || inventory.Data != 1 {
				t.Fatal("rebuild did not remove deletes/coalesce data", stage, inventory)
			}
			entry[stage].(map[string]any)["after"] = inventory
			if tbl.CurrentSnapshot().SnapshotID == snapshots[stage] {
				t.Fatal("no rebuild publication")
			}
		}
		if unrelated == 1 {
			// A delete-only update leaves no live target rows. Restore must stay empty,
			// not resurrect the old arrays or accidentally expose the clearing snapshot.
			deletes := Plan{ns, "empty-target", map[string]string{"raw": publication.RawLocation, "items": publication.ItemsLocation}, []Mutation{{"target", "stable", 3, "", true}, {"target", "ghost", 3, "", true}}}
			for _, stage := range []string{"raw", "items"} {
				l.commitAndClose(l.prepare(deletes, stage, 1))
			}
			l.must(p.Publish(ctx, deletes, 1))
			applyState(state, deletes)
			_, err = p.CloseLifecycleOperation(ctx, ns, deletes.Operation, 1)
			l.must(err)
			empty := MaintenancePlan{ns, "rebuild-empty", "target", map[string]string{}}
			for _, stage := range []string{"raw", "items"} {
				tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
				l.must(err)
				empty.Base[stage] = tbl.MetadataLocation()
			}
			l.must(p.StagePartitionRebuild(ctx, q, empty, 1))
			l.must(p.AdoptPartitionRebuild(ctx, empty, 1))
			l.oracle(ns, state)
			old, err := p.RecoverPartitionRebuild(ctx, m)
			l.must(err)
			if old != publication {
				t.Fatal("old rebuild recovery changed")
			}
			l.check("empty_partition_rebuild_and_old_receipt_recovery")
			_, err = p.CloseLifecycleOperation(ctx, ns, empty.Operation, 1)
			l.must(err)
			for i := 0; i < 5; i++ {
				base := map[string]string{}
				for _, stage := range []string{"raw", "items"} {
					tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
					l.must(err)
					base[stage] = tbl.MetadataLocation()
				}
				plan := Plan{ns, fmt.Sprintf("budget-fill-%d", i), base, []Mutation{{"target", fmt.Sprintf("fill-%d", i), 1, soakBody(i, "fill", "owner", 1), false}}}
				for _, stage := range []string{"raw", "items"} {
					l.commitAndClose(l.prepare(plan, stage, 1))
				}
				l.must(p.Publish(ctx, plan, 1))
				applyState(state, plan)
				_, err = p.CloseLifecycleOperation(ctx, ns, plan.Operation, 1)
				l.must(err)
			}
			over := MaintenancePlan{ns, "rebuild-over-budget", "target", map[string]string{}}
			for _, stage := range []string{"raw", "items"} {
				tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
				l.must(err)
				over.Base[stage] = tbl.MetadataLocation()
			}
			if err := p.StagePartitionRebuild(ctx, q, over, 1); err == nil || !strings.Contains(err.Error(), "input budget") {
				t.Fatal("oversized rebuild not rejected", err)
			}
			var attempts int
			l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2`, ns, over.Operation).Scan(&attempts))
			if attempts != 0 {
				t.Fatal("over-budget engine work admitted")
			}
			l.oracle(ns, state)
			l.check("oversized_partition_rejected_before_engine_writes")
		}
	}
	l.check("partition_rebuild_exact_and_pruned_at_1_16_128")
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}
