package fileplane

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"jsonstorage/internal/execution/trino"
)

var errMetadataBudget = errors.New("qualification metadata-open budget exceeded")

// Count object sizes at Open, NOT downloaded bytes. Repeated opens are counted
// repeatedly. This observes library FileIO, not separately resolved catalog IO.
type maintenanceIO struct {
	iceio.WriteFileIO
	mu                    sync.Mutex
	limit, opens, parquet int
	objectBytes           int64
	paths                 map[string]bool
	blocked               bool
}

func (a *maintenanceIO) Open(path string) (iceio.File, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.limit > 0 && a.opens >= a.limit {
		a.blocked = true
		return nil, errMetadataBudget
	}
	f, err := a.WriteFileIO.Open(path)
	if err != nil {
		return nil, err
	}
	s, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	a.opens++
	a.objectBytes += s.Size()
	if a.paths == nil {
		a.paths = map[string]bool{}
	}
	a.paths[path] = true
	if strings.HasSuffix(path, ".parquet") {
		a.parquet++
	}
	return f, nil
}
func (a *maintenanceIO) evidence() map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return map[string]any{"opens": a.opens, "unique_objects": len(a.paths), "opened_object_bytes": a.objectBytes, "parquet_opens": a.parquet, "budget_blocked": a.blocked, "open_limit": a.limit}
}
func maintenanceObserved(ctx context.Context, tbl *table.Table, p *Plane, limit int) (*table.Table, *maintenanceIO, error) {
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, nil, err
	}
	a := &maintenanceIO{WriteFileIO: fs.(iceio.WriteFileIO), limit: limit}
	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(context.Context) (iceio.IO, error) { return a, nil }, p.Catalog), a, nil
}

func maintenanceRows(changes []Mutation, stage string) ([]map[string]any, error) {
	_, raw, items, err := (Plan{Mutations: changes}).rows()
	if stage == "items" {
		return items, err
	}
	return raw, err
}
func maintenanceAppend(ctx context.Context, tbl *table.Table, stage string, changes []Mutation, replace bool) (*table.Table, error) {
	tx := tbl.NewTransaction()
	if replace {
		keys, _, _, err := (Plan{Mutations: changes}).rows()
		if err != nil {
			return nil, err
		}
		ks, err := schema(stage).Select(true, "tenant", "id")
		if err != nil {
			return nil, err
		}
		r, err := record(ks, keys)
		if err != nil {
			return nil, err
		}
		deletes, err := tx.WriteEqualityDeletes(ctx, []int{1, 2}, array.IterFromReader(r))
		r.Release()
		if err != nil {
			return nil, err
		}
		if err = tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(ctx); err != nil {
			return nil, err
		}
	}
	rows, err := maintenanceRows(changes, stage)
	if err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		r, err := record(schema(stage), rows)
		if err != nil {
			return nil, err
		}
		err = tx.Append(ctx, r, nil)
		r.Release()
		if err != nil {
			return nil, err
		}
	}
	return tx.Commit(ctx)
}

// Single-spec identity-tenant fixture only. Reject global/mixed partitions and
// over-budget work; do not generalize this into a production coverage proof.
func maintenanceCoverage(tasks []table.FileScanTask) (data, deletes []iceberg.DataFile, err error) {
	seen := map[string]bool{}
	var bytes int64
	for _, task := range tasks {
		if len(task.DeleteFiles) != 0 || len(task.DeletionVectorFiles) != 0 {
			return nil, nil, errors.New("unsupported non-equality delete coverage")
		}
		if task.File.Partition()[1000] != "target" {
			return nil, nil, errors.New("non-target data")
		}
		data = append(data, task.File)
		bytes += task.File.FileSizeBytes()
		for _, df := range task.EqualityDeleteFiles {
			if df.Partition()[1000] != "target" || df.ContentType() != iceberg.EntryContentEqDeletes {
				return nil, nil, errors.New("global/mixed delete coverage")
			}
			if !seen[df.FilePath()] {
				seen[df.FilePath()] = true
				deletes = append(deletes, df)
				bytes += df.FileSizeBytes()
			}
		}
	}
	if len(data) == 0 || len(deletes) == 0 || len(data)+len(deletes) > 8 || bytes > 4<<20 {
		return nil, nil, errors.New("rewrite data budget or missing delete")
	}
	return
}

func maintenanceExact(l *live, ns, stage string, snapshot int64, state map[key]Mutation) {
	var changes []Mutation
	for _, m := range state {
		changes = append(changes, m)
	}
	sort.Slice(changes, func(i, j int) bool {
		if changes[i].Tenant == changes[j].Tenant {
			return changes[i].ID < changes[j].ID
		}
		return changes[i].Tenant < changes[j].Tenant
	})
	var want [][]any
	columns, order := "tenant,id,revision,body", "tenant,id"
	if stage == "raw" {
		for _, m := range changes {
			want = append(want, []any{m.Tenant, m.ID, m.Revision, m.Body})
		}
	} else {
		rows, err := maintenanceRows(changes, stage)
		l.must(err)
		for _, r := range rows {
			want = append(want, []any{r["tenant"], r["id"], r["revision"], r["ordinal"], r["label"], r["version"], r["price"], r["account"], r["owner"]})
		}
		columns = "tenant,id,revision,ordinal,label,version,cast(price AS varchar),account,owner"
		order = "tenant,id,ordinal"
	}
	_, err := soakCheck(l.ctx, l.q, fmt.Sprintf("SELECT %s FROM lake.%s.%s FOR VERSION AS OF %d ORDER BY %s", columns, ns, stage, snapshot, order), want)
	l.must(err)
}

func TestComposeFilePlaneMaintenance(t *testing.T) {
	if os.Getenv("FILEPLANE_MAINTENANCE") != "1" {
		t.Skip("explicit maintenance probe required")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("requires isolated Compose")
	}
	report := map[string]any{"profile": "maintenance", "rewrite_api": "ExecuteCompactionGroup + NewRewrite", "scale_qualified": false, "online_maintenance_qualified": false, "automatic_maintenance": false, "catalog_fenced_maintenance": false, "bounded_prepare_gate_passed": true, "metadata_open_limit": 32, "partition_scheme": "identity(tenant), one spec", "metadata_scope": "library FileIO only; opened sizes, not network bytes"}
	defer func() {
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
	var cases []map[string]any
	defer func() { report["cases"] = cases }()
	for _, unrelated := range []int{1, 16, 128} {
		ns := fmt.Sprintf("fm_%d", time.Now().UnixNano())
		report["namespace"] = ns
		l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
		var seed, updates []Mutation
		for _, id := range []string{"replace", "delete", "empty", "stay"} {
			seed = append(seed, Mutation{"target", id, 1, soakBody(0, id, "owner", 3), false})
		}
		updates = []Mutation{{"target", "replace", 2, soakBody(1, "replace", "owner", 1), false}, {"target", "delete", 2, "", true}, {"target", "empty", 2, soakBody(1, "empty", "owner", 0), false}}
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
			t.Logf("MAINTENANCE_PROGRESS unrelated=%d stage=%s", unrelated, stage)
			tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "write.parquet.compression-codec": "zstd", "write.target-file-size-bytes": "8388608"}))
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
			maintenanceExact(l, ns, stage, old, state)
			observed, scanIO, err := maintenanceObserved(ctx, tbl, p, 0)
			l.must(err)
			tasks, err := observed.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("tenant"), "target"))).PlanFiles(ctx)
			l.must(err)
			data, deletes, err := maintenanceCoverage(tasks)
			l.must(err)
			if len(data) != 2 || len(deletes) != 1 {
				t.Fatal("target rewrite shape changed")
			}
			// Use the maintained streaming executor to read actual target data
			// with equality deletes applied. The reference is ONLY an oracle.
			worker, workerIO, err := maintenanceObserved(ctx, tbl, p, 32)
			l.must(err)
			var inputBytes int64
			allowed := map[string]bool{}
			for _, df := range data {
				inputBytes += df.FileSizeBytes()
				allowed[df.FilePath()] = true
			}
			for _, df := range deletes {
				allowed[df.FilePath()] = true
			}
			result, err := table.ExecuteCompactionGroup(ctx, worker, table.CompactionTaskGroup{PartitionKey: "target", Tasks: tasks, TotalSizeBytes: inputBytes}, table.WithCompactionScanConcurrency(1))
			l.must(err)
			for path := range workerIO.paths {
				if !allowed[path] {
					t.Fatal("compaction worker read outside selected file set")
				}
			}
			if result.BytesAfter > 4<<20 || len(result.OldDataFiles) != len(data) {
				t.Fatal("compaction worker output/input bounds")
			}
			added := result.NewDataFiles
			if len(added) != 1 {
				t.Fatalf("expected one compacted file, got %d", len(added))
			}
			bounded, budgetIO, err := maintenanceObserved(ctx, tbl, p, 32)
			l.must(err)
			budgetErr := bounded.NewTransaction().NewRewrite(nil).Apply(data, added, deletes).Commit(ctx)
			if budgetErr != nil && !budgetIO.blocked {
				l.must(budgetErr)
			}
			if budgetIO.blocked {
				report["bounded_prepare_gate_passed"] = false
				if budgetErr == nil {
					t.Fatal("library swallowed metadata budget failure")
				}
			}
			unchanged, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
			l.must(err)
			if unchanged.MetadataLocation() != tbl.MetadataLocation() {
				t.Fatal("uncommitted budget probe changed catalog")
			}
			// Uncapped reference probe ONLY, to measure the scaling defect and
			// validate semantics. This is not the production maintenance path.
			observed, rewriteIO, err := maintenanceObserved(ctx, tbl, p, 0)
			l.must(err)
			tx := observed.NewTransaction()
			at := time.Now()
			l.must(tx.NewRewrite(nil).Apply(data, added, deletes).Commit(ctx))
			preparedMS := time.Since(at).Milliseconds()
			prepareEvidence := rewriteIO.evidence()
			rewritten, err := tx.Commit(ctx)
			l.must(err)
			rewriteEvidence := rewriteIO.evidence()
			maintenanceExact(l, ns, stage, rewritten.CurrentSnapshot().SnapshotID, state)
			maintenanceExact(l, ns, stage, old, state)
			latest, err := rewritten.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("tenant"), "target"))).PlanFiles(ctx)
			l.must(err)
			if len(latest) != 1 || len(latest[0].DeleteFiles) != 0 || len(latest[0].EqualityDeleteFiles) != 0 {
				t.Fatal("target not compacted or delete still present")
			}
			// A delete can stop applying to new high-sequence files while still
			// being retained in the snapshot. Check actual live file references,
			// not only the scan tasks' applicable-delete lists.
			_, err = soakCheck(ctx, c, fmt.Sprintf(`SELECT cast(content AS bigint),count(*) FROM lake.%s."%s$files" GROUP BY content ORDER BY 1`, ns, stage), [][]any{{0, unrelated + 1}})
			l.must(err)
			entry[stage] = map[string]any{"target_data_files": len(data), "target_delete_files": len(deletes), "replacement_files": len(added), "candidate_scan": scanIO.evidence(), "worker": workerIO.evidence(), "worker_input_data_bytes": inputBytes, "worker_output_data_bytes": result.BytesAfter, "budget_probe": budgetIO.evidence(), "prepare": prepareEvidence, "rewrite": rewriteEvidence, "prepare_ms": preparedMS, "old_snapshot": old, "new_snapshot": rewritten.CurrentSnapshot().SnapshotID, "old_and_new_exact": true, "budget_probe_catalog_unchanged": true}
		}
	}
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}

func TestMaintenanceBudgetStopsBeforeUnderlyingOpen(t *testing.T) {
	a := &maintenanceIO{limit: 1, opens: 1}
	if _, err := a.Open("unrelated.avro"); !errors.Is(err, errMetadataBudget) || !a.blocked {
		t.Fatal("budget did not reject before storage access")
	}
}

func TestMaintenanceCoverageRequiresPartitionedEqualityDeletes(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
	file := func(content iceberg.ManifestEntryContent, partition string, size int64) iceberg.DataFile {
		t.Helper()
		b, err := iceberg.NewDataFileBuilder(spec, content, fmt.Sprintf("%s-%d.parquet", partition, content), iceberg.ParquetFile, map[int]any{1000: partition}, nil, nil, 1, size)
		if err != nil {
			t.Fatal(err)
		}
		return b.Build()
	}
	data := file(iceberg.EntryContentData, "target", 128)
	del := file(iceberg.EntryContentEqDeletes, "target", 128)
	task := table.FileScanTask{File: data, EqualityDeleteFiles: []iceberg.DataFile{del, del}}
	d, deletes, err := maintenanceCoverage([]table.FileScanTask{task})
	if err != nil || len(d) != 1 || len(deletes) != 1 {
		t.Fatalf("equality-delete coverage/dedup: %v", err)
	}
	for _, bad := range []table.FileScanTask{
		{File: data},
		{File: data, DeleteFiles: []iceberg.DataFile{del}},
		{File: data, EqualityDeleteFiles: []iceberg.DataFile{file(iceberg.EntryContentEqDeletes, "other", 128)}},
		{File: file(iceberg.EntryContentData, "other", 128), EqualityDeleteFiles: []iceberg.DataFile{del}},
		{File: file(iceberg.EntryContentData, "target", 5<<20), EqualityDeleteFiles: []iceberg.DataFile{del}},
	} {
		if _, _, err := maintenanceCoverage([]table.FileScanTask{bad}); err == nil {
			t.Fatal("unsafe or over-budget coverage accepted")
		}
	}
}
