package lakemaintenance

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/memblob"
)

// Exercise the real sorted writer, rather than only its footer helper. Scope
// prefixes exceed the default truncation width and must survive maintenance.
func TestSortedPostingPreservesScopeMetrics(t *testing.T) {
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
	limits, _ := DataLayoutBudgets(PostingSortedDataLayoutV2)
	fs := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: limits, exclusive: map[string]bool{}}}
	spec := bulkMetricsSpec()
	schema := bulkMetricsSchema()
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2", "write.metadata.metrics.default": "truncate(16)"})
	if err != nil {
		t.Fatal(err)
	}
	tbl := table.New(table.Identifier{"postings_p"}, meta, "", func(context.Context) (iceio.IO, error) { return fs, nil }, nil)
	tenant := strings.Repeat("shared-prefix-", 4) + "target"
	digest := strings.Repeat("a", 64)
	var tasks []table.FileScanTask
	for _, name := range []string{"a", "b"} {
		input := writeBulkMetricsFixture(t, filepath.Join(t.TempDir(), name+".parquet"), tenant, digest, true)
		path := "s3://fixture/t/" + name + ".parquet"
		wire, err := os.ReadFile(input.Source)
		if err != nil {
			t.Fatal(err)
		}
		if err = cloud.WriteFile(path, wire); err != nil {
			t.Fatal(err)
		}
		df, err := partitionedBulkDataFile(ctx, schema, spec, meta.Properties(), input, path)
		if err != nil {
			t.Fatal(err)
		}
		tasks = append(tasks, table.FileScanTask{File: df})
	}
	result, err := executeSortedPostingCompaction(ctx, tbl, table.CompactionTaskGroup{Tasks: tasks}, PostingSortedDataLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.NewDataFiles) == 0 {
		t.Fatal("missing outputs")
	}
	tenantField, _ := tbl.Schema().FindFieldByName("tenant")
	digestField, _ := tbl.Schema().FindFieldByName("value_digest")
	var rows int64
	for _, df := range result.NewDataFiles {
		rows += df.Count()
		if string(df.LowerBoundValues()[tenantField.ID]) != tenant || string(df.UpperBoundValues()[tenantField.ID]) != tenant || string(df.LowerBoundValues()[digestField.ID]) != digest || string(df.UpperBoundValues()[digestField.ID]) != digest {
			t.Fatal("maintenance lost full scope/digest bounds", df.LowerBoundValues(), df.UpperBoundValues())
		}
		if df.ValueCounts()[tenantField.ID] != df.Count() {
			t.Fatal("maintenance lost value counts")
		}
	}
	if rows != 6 {
		t.Fatal("rewritten population changed", rows)
	}
	if meta.Properties()["write.metadata.metrics.column.tenant"] != "" {
		t.Fatal("writer changed source DDL")
	}
	writer, err := compactionLayoutTable(tbl, OccurrenceDataLayoutV1)
	if err != nil || writer.Metadata().Properties()["write.metadata.metrics.column.tenant"] != "full" {
		t.Fatal("occurrence writer loses scope metrics", err)
	}
}
