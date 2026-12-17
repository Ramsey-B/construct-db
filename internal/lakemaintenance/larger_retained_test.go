package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Uses the actual bounded Compact commit path on CURRENT records. Never adopts
// old-snapshot scratch files. Original snapshots/files remain readable.
func TestLargerRetainedIntegration(t *testing.T) {
	if os.Getenv("LAKE_LARGER_RETAINED") != "1" {
		t.Skip("explicit retained policy qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	const warehouse = "preflight_1792189264997283105"
	const name = "c_f30f79f534a1cc42c6e0f97b6797a1f133f54fd916b0e8250dfaa93a"
	cat, err := rest.NewCatalog(ctx, "larger-policy", "http://catalog:8181/catalog", rest.WithWarehouseLocation(warehouse), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}))
	if err != nil {
		t.Fatal(err)
	}
	ident := table.Identifier{"generic", name}
	before, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := iceio.LoadFS(ctx, iceberg.Properties{"s3.endpoint": "http://minio:9000", "s3.region": "us-east-1", "s3.access-key-id": "lake-local", "s3.secret-access-key": "lake-local-test-password", "s3.force-virtual-addressing": "false"}, before.MetadataLocation())
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := func(loaded *table.Table, snapshot int64) (map[string][32]byte, int) {
		t.Helper()
		tbl := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
		scan := tbl.Scan(table.WithSnapshotID(snapshot), table.WitMaxConcurrency(1), table.WithArrowBatchSize(8))
		defer scan.Close()
		tasks, e := scan.PlanFiles(ctx)
		if e != nil {
			t.Fatal(e)
		}
		if len(tasks) > 1100 {
			t.Fatal("inventory budget")
		}
		for i := range tasks {
			if len(tasks[i].EqualityDeleteFiles)+len(tasks[i].DeletionVectorFiles) != 0 {
				t.Fatal("unqualified delete type")
			}
			tasks[i].File, e = normalizeParquet(tasks[i].File)
			if e != nil {
				t.Fatal(e)
			}
			for j := range tasks[i].DeleteFiles {
				tasks[i].DeleteFiles[j], e = normalizeParquet(tasks[i].DeleteFiles[j])
				if e != nil {
					t.Fatal(e)
				}
			}
		}
		schema, records, e := scan.ReadTasks(ctx, tasks)
		if e != nil {
			t.Fatal(e)
		}
		columns := make([]string, len(schema.Fields()))
		idIndex := -1
		for i, f := range schema.Fields() {
			columns[i] = f.Name
			if f.Name == "record_id" {
				idIndex = i
			}
		}
		if idIndex < 0 {
			t.Fatal("missing identity")
		}
		out := map[string][32]byte{}
		for batch, e := range records {
			if e != nil {
				t.Fatal(e)
			}
			for row := 0; row < int(batch.NumRows()); row++ {
				values := make([]any, len(columns))
				for col := range values {
					values[col] = batch.Column(col).GetOneForMarshal(row)
				}
				id, ok := values[idIndex].(string)
				if !ok {
					batch.Release()
					t.Fatal("invalid identity")
				}
				wire, e := json.Marshal(struct {
					Columns []string
					Values  []any
				}{columns, values})
				if e != nil {
					batch.Release()
					t.Fatal(e)
				}
				if _, found := out[id]; found {
					batch.Release()
					t.Fatal("duplicate identity")
				}
				out[id] = sha256.Sum256(wire)
			}
			batch.Release()
		}
		t.Logf("larger_fingerprint snapshot=%d rows=%d files=%d", snapshot, len(out), len(tasks))
		return out, len(tasks)
	}
	baseline := before.CurrentSnapshot().SnapshotID
	prefix := "larger-integrated-20261018"
	if os.Getenv("LAKE_LARGER_RESUME") == "1" {
		// Explicitly reconcile the stopped 32-MiB-input run. Its failed job
		// must not have committed, and all successful jobs must preserve the
		// original population before any new work is admitted.
		if baseline != 2242083943800449781 {
			t.Fatal("unexpected resume head; inspect outcome", baseline)
		}
		if _, found, e := findOperation(before, "larger-integrated-20261018-031", "data", "", LargerDataLayout); e != nil || found {
			t.Fatal("failed operation outcome differs", e)
		}
		baseline = 1013248836968401968
		prefix = "larger-headroom-20261018"
	}
	want, initial := fingerprint(before, baseline)
	if len(want) != 33533 || initial < 1000 {
		t.Fatal("unexpected retained baseline; do not repeat rewrite", len(want), initial)
	}
	if baseline != before.CurrentSnapshot().SnapshotID {
		current, _ := fingerprint(before, before.CurrentSnapshot().SnapshotID)
		if !reflect.DeepEqual(want, current) {
			t.Fatal("partial run changed current population")
		}
	}
	budgets, _ := DataLayoutBudgets(LargerDataLayout)
	c := Config{DataLayout: LargerDataLayout, Kind: "data", Catalog: "http://catalog:8181/catalog", Warehouse: warehouse, Namespace: "generic", Table: name, S3Endpoint: "http://minio:9000", S3Region: "us-east-1", S3Key: "lake-local", S3Secret: "lake-local-test-password", Budgets: budgets}
	converged := false
	for i := 0; i < 100; i++ {
		// Use the existing bounded metadata rewrite to prevent repeated data
		// commits accumulating enough tiny manifests to exhaust open budgets.
		// This is explicit test orchestration, not an automatic scheduler.
		if i%20 == 0 {
			current, e := cat.LoadTable(ctx, ident)
			if e != nil {
				t.Fatal(e)
			}
			m := c
			m.Kind, m.DataLayout, m.Budgets = "manifests", "", DefaultBudgets()
			m.ExpectedUUID, m.ExpectedSnapshot = current.Metadata().TableUUID().String(), current.CurrentSnapshot().SnapshotID
			m.Operation = fmt.Sprintf("%s-manifests-%03d", prefix, i)
			r, e := Compact(ctx, m)
			wire, _ := json.Marshal(r)
			t.Logf("larger_manifest_job %s", wire)
			if e != nil || r.Replayed {
				t.Fatal("bounded metadata rewrite", e)
			}
		}
		current, e := cat.LoadTable(ctx, ident)
		if e != nil {
			t.Fatal(e)
		}
		c.ExpectedUUID = current.Metadata().TableUUID().String()
		c.ExpectedSnapshot = current.CurrentSnapshot().SnapshotID
		c.Operation = fmt.Sprintf("%s-%03d", prefix, i)
		r, e := Compact(ctx, c)
		wire, _ := json.Marshal(r)
		t.Logf("larger_job %s", wire)
		if e != nil {
			t.Fatal("bounded rewrite", e)
		}
		if r.Replayed {
			t.Fatal("not a fresh operation; inspect retained outcome")
		}
		if r.Noop {
			converged = true
			break
		}
		if r.RemovedDataFiles <= r.AddedDataFiles {
			t.Fatal("rewrite did not reduce file count")
		}
	}
	if !converged {
		t.Fatal("100-job bound")
	}
	after, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	got, final := fingerprint(after, after.CurrentSnapshot().SnapshotID)
	held, _ := fingerprint(after, baseline)
	if !reflect.DeepEqual(want, got) || !reflect.DeepEqual(want, held) || final*4 > initial || !before.Schema().Equals(after.Schema()) || !layoutCommitProperties(before.Metadata().Properties(), after.Metadata().Properties(), before.Schema()) {
		t.Fatal("retained/current/full-column/layout contract")
	}
	for _, s := range before.Metadata().Snapshots() {
		if after.Metadata().SnapshotByID(s.SnapshotID) == nil {
			t.Fatal("lost retained snapshot")
		}
	}
	events, _ := os.ReadFile("/sys/fs/cgroup/memory.events")
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	t.Logf("larger_integrated exact_rows=%d initial_files=%d final_files=%d before=%d after=%d all_snapshots_retained=true memory_peak=%s memory_events=%q", len(want), initial, final, baseline, after.CurrentSnapshot().SnapshotID, peak, events)
}
