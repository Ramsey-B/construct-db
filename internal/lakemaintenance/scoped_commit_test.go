//go:build scopedcommit

package lakemaintenance

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/memblob"
)

type scopedCatalog struct {
	meta    table.Metadata
	fs      table.FSysF
	commits int
}

func (c *scopedCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	return table.New(id, c.meta, "s3://fixture/t/metadata/v1.json", c.fs, c), nil
}
func (c *scopedCatalog) CommitTable(_ context.Context, _ table.Identifier, req []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	for _, r := range req {
		if err := r.Validate(c.meta); err != nil {
			return nil, "", err
		}
	}
	m, err := table.UpdateTableMetadata(c.meta, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.meta = m
	c.commits++
	return m, "s3://fixture/t/metadata/v1.json", nil
}

func TestScopedCommitValidation(t *testing.T) {
	for _, tc := range []string{"valid", "unknown-bounds", "bad-bounds", "missing", "forged-bucket", "forged-wide", "duplicate-output", "no-proof", "wrong-spec", "stale", "mixed-spec"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			bucket := memblob.OpenBucket(nil)
			defer bucket.Close()
			cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
			fio := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: DefaultBudgets()}}
			fs := func(context.Context) (iceio.IO, error) { return fio, nil }
			spec := testScopeSpec()
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
			if err != nil {
				t.Fatal(err)
			}
			cat := &scopedCatalog{meta: meta, fs: fs}
			tbl, _ := cat.LoadTable(ctx, table.Identifier{"test", "records"})
			makeFile := func(name string, value int32, currentSpec iceberg.PartitionSpec) iceberg.DataFile {
				f, e := iceberg.NewDataFileBuilder(currentSpec, iceberg.EntryContentData, "s3://fixture/t/"+name+".parquet", iceberg.ParquetFile, map[int]any{currentSpec.Field(0).FieldID: value}, nil, nil, 1, 1)
				if e != nil {
					t.Fatal(e)
				}
				return f.Build()
			}
			old := makeFile("old", 0, spec)
			other := makeFile("other", 1, spec)
			var seed []iceberg.DataFile
			for _, f := range []iceberg.DataFile{old, other} {
				if e := fio.WriteFile(f.FilePath(), []byte("x")); e != nil {
					t.Fatal(e)
				}
				tx := tbl.NewTransaction()
				seed = append(seed, f)
				if tc == "forged-wide" && len(seed) < 2 {
					continue
				}
				if e := tx.AddDataFiles(ctx, seed, nil); e != nil {
					t.Fatal(e)
				}
				tbl, err = tx.Commit(ctx)
				if err != nil {
					t.Fatal(err)
				}
				seed = nil
			}
			if tc == "mixed-spec" {
				tx := tbl.NewTransaction()
				if e := tx.UpdateSpec(true).RemoveField("key_bucket").AddField("record_id", iceberg.BucketTransform{NumBuckets: 32}, "bucket32").Commit(); e != nil {
					t.Fatal(e)
				}
				tbl, err = tx.Commit(ctx)
				if err != nil {
					t.Fatal(err)
				}
				spec = tbl.Spec()
				old = makeFile("new-spec", 0, spec)
				if e := fio.WriteFile(old.FilePath(), []byte("x")); e != nil {
					t.Fatal(e)
				}
				tx = tbl.NewTransaction()
				if e := tx.AddDataFiles(ctx, []iceberg.DataFile{old}, nil); e != nil {
					t.Fatal(e)
				}
				tbl, err = tx.Commit(ctx)
				if err != nil {
					t.Fatal(err)
				}
			}
			// Provenance is job-local, so previously created paths cannot be replayed as new.
			if tc == "unknown-bounds" || tc == "bad-bounds" {
				// Construct an ephemeral native fixture with absent/invalid optional
				// summaries. This is test setup only, never a production IO adapter.
				snap := tbl.CurrentSnapshot()
				manifests, e := snap.Manifests(fio)
				if e != nil {
					t.Fatal(e)
				}
				for i, m := range manifests {
					builder := iceberg.NewManifestFile(2, m.FilePath(), m.Length(), m.PartitionSpecID(), m.SnapshotID()).Content(m.ManifestContent()).SequenceNum(m.SequenceNum(), m.MinSequenceNum()).AddedFiles(m.AddedDataFiles()).ExistingFiles(m.ExistingDataFiles()).DeletedFiles(m.DeletedDataFiles()).AddedRows(m.AddedRows()).ExistingRows(m.ExistingRows()).DeletedRows(m.DeletedRows())
					if tc == "bad-bounds" {
						bad := []byte{1}
						builder.Partitions([]iceberg.FieldSummary{{LowerBound: &bad, UpperBound: &bad}})
					}
					manifests[i] = builder.Build()
				}
				w, e := cloud.Create(snap.ManifestList)
				if e != nil {
					t.Fatal(e)
				}
				e = iceberg.WriteManifestList(2, w, snap.SnapshotID, snap.ParentSnapshotID, &snap.SequenceNumber, 0, manifests)
				closeErr := w.Close()
				if e != nil || closeErr != nil {
					t.Fatal(e, closeErr)
				}
			}
			fio.b = &budget{limits: DefaultBudgets(), exclusive: make(map[string]bool)}
			added := makeFile("fresh", 0, spec)
			if tc != "no-proof" {
				if e := fio.WriteFile(added.FilePath(), []byte("x")); e != nil {
					t.Fatal(e)
				}
			}
			snapshot := tbl.CurrentSnapshot().SnapshotID
			switch tc {
			case "missing":
				old = makeFile("missing", 0, spec)
			case "forged-bucket", "forged-wide":
				old = makeFile("other", 0, spec) // same path, false partition
			case "duplicate-output":
				added = old
			case "wrong-spec":
				old = scopedFile{DataFile: old, spec: 123, partition: old.Partition()}
			case "stale":
				snapshot++
			}
			tx := tbl.NewTransaction()
			err = tx.NewRewrite(nil).InExclusiveBucket(snapshot, spec.ID(), 0).Apply([]iceberg.DataFile{old}, []iceberg.DataFile{added}, nil).Commit(ctx)
			if tc == "valid" || tc == "unknown-bounds" {
				if err != nil {
					t.Fatal(err)
				}
				tbl, err = tx.Commit(ctx)
				if err != nil {
					t.Fatal(err)
				}
				tasks, err := tbl.Scan().PlanFiles(ctx)
				if err != nil || len(tasks) != 2 {
					t.Fatal("unexpected live files", err, len(tasks))
				}
				for _, task := range tasks {
					if task.File.FilePath() != added.FilePath() && task.File.FilePath() != other.FilePath() {
						t.Fatal("stale file remains")
					}
				}
			} else if err == nil {
				t.Fatal("unsafe rewrite accepted", tc)
			} else {
				t.Log(fmt.Sprint(err))
			}
			if tc == "mixed-spec" && (err == nil || !strings.Contains(err.Error(), "mixed partition specs")) {
				t.Fatal("wrong mixed-spec refusal", err)
			}
		})
	}
}
