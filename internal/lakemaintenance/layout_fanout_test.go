package lakemaintenance

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Qualification only: write scratch files from one immutable synthetic cut.
// There is deliberately no catalog on the writer and no commit/delete action.
// Operational maintenance limits are not changed by this larger-file control.
func TestLayoutFanoutControl(t *testing.T) {
	mode := os.Getenv("LAKE_LAYOUT_FANOUT")
	if mode != "1" && mode != "inspect" {
		t.Skip("explicit retained-fixture layout control")
	}
	const warehouse = "preflight_1792189264997283105"
	const name = "c_f30f79f534a1cc42c6e0f97b6797a1f133f54fd916b0e8250dfaa93a"
	const snapshot int64 = 2519629685367593235
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cat, err := rest.NewCatalog(ctx, "fanout-control", "http://catalog:8181/catalog", rest.WithWarehouseLocation(warehouse), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}))
	if err != nil {
		t.Fatal(err)
	}
	ident := table.Identifier{"generic", name}
	loaded, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Metadata().SnapshotByID(snapshot) == nil {
		t.Fatal("pinned source missing")
	}
	if !loaded.Spec().IsUnpartitioned() || loaded.Metadata().SnapshotByID(snapshot).SchemaID == nil || *loaded.Metadata().SnapshotByID(snapshot).SchemaID != loaded.Schema().ID {
		t.Fatal("control requires unchanged schema and one unpartitioned group")
	}
	fs, err := iceio.LoadFS(ctx, iceberg.Properties{"s3.endpoint": "http://minio:9000", "s3.region": "us-east-1", "s3.access-key-id": "lake-local", "s3.secret-access-key": "lake-local-test-password", "s3.force-virtual-addressing": "false"}, loaded.MetadataLocation())
	if err != nil {
		t.Fatal(err)
	}
	planning := &budget{limits: Budgets{Opens: 16, ReadBytes: 16 << 20, MetadataBytes: 16 << 20}}
	source := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(context.Context) (iceio.IO, error) {
		return boundedIO{IO: fs, ctx: ctx, b: planning, readOnly: true}, nil
	}, nil)
	tasks, err := source.Scan(table.WithSnapshotID(snapshot), table.WitMaxConcurrency(2)).PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var input, rows int64
	for i := range tasks {
		if len(tasks[i].DeleteFiles)+len(tasks[i].EqualityDeleteFiles)+len(tasks[i].DeletionVectorFiles) != 0 {
			t.Fatal("delete-bearing source not qualified")
		}
		tasks[i].File, err = normalizeParquet(tasks[i].File)
		if err != nil {
			t.Fatal(err)
		}
		input += tasks[i].File.FileSizeBytes()
		rows += tasks[i].File.Count()
	}
	if len(tasks) != 1009 || rows != 33533 || input > 4<<30 {
		t.Fatal("source population/budget", len(tasks), rows, input)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].File.FilePath() < tasks[j].File.FilePath() })
	t.Logf("fanout_source snapshot=%d files=%d rows=%d bytes=%d", snapshot, len(tasks), rows, input)
	if mode == "inspect" {
		// Read-only recovery of the exact source file set. This mode never enters
		// the writer; useful when a downstream oracle fails after scratch output.
		paths := make([]string, len(tasks))
		for i := range tasks {
			paths[i] = tasks[i].File.FilePath()
		}
		wire, e := json.Marshal(paths)
		if e != nil {
			t.Fatal(e)
		}
		f, e := os.OpenFile("/tmp/layout-fanout-source.json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			t.Fatal(e)
		}
		_, e = f.Write(wire)
		closeErr := f.Close()
		if e != nil || closeErr != nil {
			t.Fatal(e, closeErr)
		}
		t.Log("fanout_inspect complete=true writes=0 commits=0")
		return
	}
	type output struct {
		Path        string
		Rows, Bytes int64
	}
	result := struct {
		Metadata   string
		Snapshot   int64
		InputFiles int
		InputBytes int64
		Rows       int64
		Files      []output
	}{Metadata: loaded.MetadataLocation(), Snapshot: snapshot, InputFiles: len(tasks), InputBytes: input, Rows: rows}
	seen := map[string]bool{}
	for _, task := range tasks {
		seen[task.File.FilePath()] = true
	}
	for start, group := 0, 0; start < len(tasks); group++ {
		end, size := start, int64(0)
		for end < len(tasks) && end-start < 32 && size+tasks[end].File.FileSizeBytes() <= 32<<20 {
			size += tasks[end].File.FileSizeBytes()
			end++
		}
		if end == start {
			t.Fatal("source file exceeds bounded group")
		}
		workCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		b := &budget{limits: Budgets{Opens: 256, ReadBytes: 128 << 20, MetadataBytes: 8 << 20, WriteBytes: 128 << 20}, payloads: map[string]bool{}}
		b.allowPayloads(tasks[start:end])
		writer := table.New(ident, loaded.Metadata(), loaded.MetadataLocation(), func(context.Context) (iceio.IO, error) { return boundedIO{IO: fs, ctx: workCtx, b: b}, nil }, nil)
		began := time.Now()
		got, e := executeLayoutCompaction(workCtx, writer, table.CompactionTaskGroup{Tasks: tasks[start:end], TotalSizeBytes: size}, 64<<20)
		stop()
		if e != nil {
			t.Fatalf("group=%d inputs=%d bytes=%d io=%+v: %v", group, end-start, size, b.snapshot(), e)
		}
		var expected, actual int64
		for _, task := range tasks[start:end] {
			expected += task.File.Count()
		}
		for _, df := range got.NewDataFiles {
			if seen[df.FilePath()] {
				t.Fatal("reused input/output name")
			}
			seen[df.FilePath()] = true
			f, e := fs.Open(df.FilePath())
			if e != nil {
				t.Fatal(e)
			}
			r, e := file.NewParquetReader(f)
			if e != nil {
				f.Close()
				t.Fatal(e)
			}
			actual += r.NumRows()
			for g := 0; g < r.NumRowGroups(); g++ {
				if r.MetaData().RowGroup(g).TotalByteSize() > 16<<20 {
					r.Close()
					t.Fatal("unbounded row group")
				}
			}
			r.Close()
			result.Files = append(result.Files, output{df.FilePath(), df.Count(), df.FileSizeBytes()})
		}
		if expected != actual {
			t.Fatal("group rows changed", expected, actual)
		}
		t.Logf("fanout_group group=%d inputs=%d outputs=%d rows=%d elapsed_ms=%d input_bytes=%d output_bytes=%d io=%+v", group, end-start, len(got.NewDataFiles), actual, time.Since(began).Milliseconds(), size, got.BytesAfter, b.snapshot())
		start = end
	}
	current, err := cat.LoadTable(ctx, ident)
	if err != nil || current.MetadataLocation() != loaded.MetadataLocation() {
		t.Fatal("source metadata changed", err)
	}
	wire, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile("/tmp/layout-fanout.json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(wire)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	t.Logf("fanout_complete inputs=%d outputs=%d rows=%d metadata_unchanged=true committed=false", len(tasks), len(result.Files), rows)
}
