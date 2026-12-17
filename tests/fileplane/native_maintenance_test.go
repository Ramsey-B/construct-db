package fileplane

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

func TestComposeFilePlaneNativeMaintenance(t *testing.T) {
	if os.Getenv("FILEPLANE_NATIVE_MAINTENANCE") != "1" {
		t.Skip("explicit native maintenance probe required")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("requires isolated Compose")
	}
	merge := "false"
	if os.Getenv("FILEPLANE_NATIVE_MANIFEST_MERGE") == "true" {
		merge = "true"
	}
	report := map[string]any{"profile": "native-maintenance", "rewrite_api": "Trino EXECUTE optimize WHERE tenant", "scale_qualified": false, "online_maintenance_qualified": false, "catalog_fenced_maintenance": false, "automatic_maintenance": false, "bounded_prepare_gate_passed": true, "metadata_request_limit": 32, "metadata_response_byte_limit": 1 << 20, "metadata_scope": "MinIO S3 trace during native optimize; observational, not a hard precommit limit", "cache_state": "fresh tables, no prior Trino reads"}
	report["automatic_manifest_merge"] = merge
	var cases []map[string]any
	defer func() {
		report["cases"] = cases
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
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
	for _, unrelated := range []int{1, 16, 128} {
		ns := fmt.Sprintf("fn_%d", time.Now().UnixNano())
		report["namespace"] = ns
		// Not a registered production/fp_* table: the catalog fence stays intact.
		l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
		var seed []Mutation
		for _, id := range []string{"replace", "delete", "empty", "stay"} {
			seed = append(seed, Mutation{"target", id, 1, soakBody(0, id, "owner", 3), false})
		}
		updates := []Mutation{{"target", "replace", 2, soakBody(1, "replace", "owner", 1), false}, {"target", "delete", 2, "", true}, {"target", "empty", 2, soakBody(1, "empty", "owner", 0), false}}
		state := map[key]Mutation{}
		applyState(state, Plan{Mutations: seed})
		applyState(state, Plan{Mutations: updates})
		for i := 0; i < unrelated; i++ {
			m := Mutation{fmt.Sprintf("other-%03d", i), "replace", 1, soakBody(i, "other", "owner", 1), false}
			state[key{m.Tenant, m.ID}] = m
		}
		entry := map[string]any{"namespace": ns, "unrelated_partitions": unrelated}
		cases = append(cases, entry)
		for _, stage := range []string{"raw", "items"} {
			t.Logf("NATIVE_MAINTENANCE_PROGRESS unrelated=%d stage=%s", unrelated, stage)
			tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": merge, "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
			l.must(err)
			tbl, err = maintenanceAppend(ctx, tbl, stage, seed, false)
			l.must(err)
			for i := 0; i < unrelated; i++ {
				tbl, err = maintenanceAppend(ctx, tbl, stage, []Mutation{state[key{fmt.Sprintf("other-%03d", i), "replace"}]}, false)
				l.must(err)
			}
			tbl, err = maintenanceAppend(ctx, tbl, stage, updates, true)
			l.must(err)
			old := tbl.CurrentSnapshot().SnapshotID
			candidate, candidateIO, err := maintenanceObserved(ctx, tbl, p, 32)
			l.must(err)
			tasks, err := candidate.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("tenant"), "target"))).PlanFiles(ctx)
			l.must(err)
			data, deletes, err := maintenanceCoverage(tasks)
			l.must(err)
			if len(data) != 2 || len(deletes) != 1 {
				t.Fatal("target rewrite shape changed")
			}
			allowed := map[string]bool{}
			for _, df := range append(data, deletes...) {
				allowed["/"+strings.TrimPrefix(df.FilePath(), "s3://")] = true
			}
			trace, err := startObjectTrace(ctx, os.Getenv("FILEPLANE_S3"))
			l.must(err)
			// Close even if a correctness assertion aborts this test.
			t.Cleanup(trace.close)
			l.must(trace.barrier(ctx))
			result, err := c.Query(ctx, fmt.Sprintf("ALTER TABLE lake.%s.%s EXECUTE optimize(file_size_threshold => '8MB') WHERE tenant = 'target'", ns, stage))
			l.must(err)
			l.must(trace.barrier(ctx))
			observed, err := trace.evidence("/"+strings.TrimPrefix(tbl.Location(), "s3://")+"/", allowed)
			trace.close()
			entry[stage] = map[string]any{"trace": observed, "query": result, "old_snapshot": old, "allowed_data_files": allowed}
			l.must(err)
			selectedManifests := map[string]bool{}
			for path := range candidateIO.paths {
				selectedManifests["/"+strings.TrimPrefix(path, "s3://")] = true
			}
			unrelatedManifestReads := 0
			for _, obj := range observed["objects"].(map[string]*traceObject) {
				if (obj.Method == "GET" || obj.Method == "HEAD") && strings.HasSuffix(obj.Path, ".avro") && !strings.Contains(obj.Path, "/snap-") && !selectedManifests[obj.Path] {
					unrelatedManifestReads += obj.Requests
				}
			}
			entry[stage].(map[string]any)["candidate_scan"] = candidateIO.evidence()
			entry[stage].(map[string]any)["unrelated_manifest_read_requests"] = unrelatedManifestReads
			if merge == "false" && unrelatedManifestReads != 0 {
				t.Fatal("unrelated manifest entries read with automatic merge disabled")
			}
			if observed["metadata_read_requests"].(int) > 32 || observed["metadata_response_bytes"].(int64) > 1<<20 {
				report["bounded_prepare_gate_passed"] = false
			}
			if observed["failed_requests"].(int) != 0 {
				t.Fatal("object requests failed")
			}
			rewritten, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			if rewritten.CurrentSnapshot().SnapshotID == old {
				t.Fatal("optimize did not commit")
			}
			maintenanceExact(l, ns, stage, rewritten.CurrentSnapshot().SnapshotID, state)
			maintenanceExact(l, ns, stage, old, state)
			latest, err := rewritten.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("tenant"), "target"))).PlanFiles(ctx)
			l.must(err)
			if len(latest) != 1 || len(latest[0].EqualityDeleteFiles) != 0 || len(latest[0].DeleteFiles) != 0 {
				t.Fatal("target not compacted")
			}
			_, err = soakCheck(ctx, c, fmt.Sprintf(`SELECT cast(content AS bigint),count(*) FROM lake.%s."%s$files" GROUP BY content ORDER BY 1`, ns, stage), [][]any{{0, unrelated + 1}})
			l.must(err)
			entry[stage].(map[string]any)["old_and_new_exact"] = true
			entry[stage].(map[string]any)["new_snapshot"] = rewritten.CurrentSnapshot().SnapshotID
		}
	}
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}
