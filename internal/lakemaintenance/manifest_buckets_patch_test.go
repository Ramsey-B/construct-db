//go:build scopedcommit

package lakemaintenance

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/memblob"
)

// Reuse the patch suite's native catalog fixture; clustering itself is upstream.
func TestBucketManifestRewrite(t *testing.T) {
	for _, tc := range []string{"single-wide", "writer-cap", "null-bucket"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			bucket := memblob.OpenBucket(nil)
			defer bucket.Close()
			b := &budget{limits: DefaultBudgets()}
			fio := boundedIO{IO: blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3")), ctx: ctx, b: b, metadataOnly: true}
			fs := func(context.Context) (iceio.IO, error) { return fio, nil }
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "key_bucket", Transform: iceberg.BucketTransform{NumBuckets: 64}})
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
			if err != nil {
				t.Fatal(err)
			}
			cat := &scopedCatalog{meta: meta, fs: fs}
			tbl, _ := cat.LoadTable(ctx, table.Identifier{"test", "records"})
			count := 2
			if tc == "writer-cap" {
				count = 33
			}
			var files []iceberg.DataFile
			for i := 0; i < count; i++ {
				var value any = int32(i)
				if tc == "null-bucket" {
					value = nil
				}
				builder, e := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, fmt.Sprintf("s3://fixture/t/%d.parquet", i), iceberg.ParquetFile, map[int]any{1000: value}, nil, nil, 1, 1)
				if e != nil {
					t.Fatal(e)
				}
				files = append(files, builder.Build())
			}
			tx := tbl.NewTransaction()
			if err = tx.AddDataFiles(ctx, files, nil); err != nil {
				t.Fatal(err)
			}
			tbl, err = tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			before := cat.commits
			writes := b.snapshot().WriteBytes
			out := Result{Kind: "bucket-manifests", Before: tbl.CurrentSnapshot().SnapshotID}
			err = rewriteManifests(ctx, tbl, b, &out)
			if tc != "single-wide" {
				if err == nil || cat.commits != before || b.snapshot().WriteBytes != writes {
					t.Fatalf("unsafe clustering wrote/published: %+v %v", out, err)
				}
				if tc == "writer-cap" && !errors.Is(err, ErrBudget) {
					t.Fatal(err)
				}
				return
			}
			if err != nil || out.RemovedManifests != 1 || out.AddedManifests != 2 || out.VerifiedManifestFiles != 2 {
				t.Fatalf("wide repair: %+v %v", out, err)
			}
			tbl, _ = cat.LoadTable(ctx, table.Identifier{"test", "records"})
			before = cat.commits
			out = Result{Kind: "bucket-manifests", Before: tbl.CurrentSnapshot().SnapshotID}
			if err = rewriteManifests(ctx, tbl, b, &out); err != nil || !out.Noop || cat.commits != before {
				t.Fatalf("not idempotent: %+v %v", out, err)
			}
		})
	}
}
