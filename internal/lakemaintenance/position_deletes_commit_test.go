//go:build scopedcommit

package lakemaintenance

import (
	"context"
	"fmt"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"gocloud.dev/blob/memblob"
	"testing"
)

func TestScopedPositionDeleteCommit(t *testing.T) {
	for _, tc := range []string{"valid", "missing", "forged-bucket", "no-proof", "duplicate-output", "wrong-spec", "stale", "mixed-spec"} {
		t.Run(tc, func(t *testing.T) { runPositionDeleteCommit(t, tc, 4) })
	}
}

func TestScopedPositionDeleteCommitGrowth(t *testing.T) {
	small := runPositionDeleteCommit(t, "valid", 4)
	large := runPositionDeleteCommit(t, "valid", 40)
	if large.Opens > small.Opens+1 || large.ReadBytes > small.ReadBytes*2 {
		t.Fatal("unrelated data entries affected delete commit", small, large)
	}
	t.Logf("DELETE_COMMIT_GROWTH small=%+v large=%+v", small, large)
}

func runPositionDeleteCommit(t *testing.T, tc string, unrelated int) IOStats {
	t.Helper()
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
	budgetState := &budget{limits: DefaultBudgets()}
	fs := func(context.Context) (iceio.IO, error) { return boundedIO{IO: cloud, ctx: ctx, b: budgetState}, nil }
	spec := testScopeSpec()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
	meta, e := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
	if e != nil {
		t.Fatal(e)
	}
	cat := &scopedCatalog{meta: meta, fs: fs}
	tbl, _ := cat.LoadTable(ctx, table.Identifier{"test", "records"})
	makeFile := func(path string, bucket int32, content iceberg.ManifestEntryContent, rows int64) iceberg.DataFile {
		b, e := iceberg.NewDataFileBuilder(spec, content, "s3://fixture/t/"+path, iceberg.ParquetFile, map[int]any{spec.Field(0).FieldID: bucket}, nil, nil, rows, 10)
		if e != nil {
			t.Fatal(e)
		}
		return b.Build()
	}
	for i := 0; i < unrelated; i++ {
		budgetState = &budget{limits: DefaultBudgets()} // separate bounded fixture publications
		tx := tbl.NewTransaction()
		if e = tx.AddDataFiles(ctx, []iceberg.DataFile{makeFile(fmt.Sprintf("d%d", i), 1, iceberg.EntryContentData, 2)}, nil); e != nil {
			t.Fatal(e)
		}
		tbl, e = tx.Commit(ctx)
		if e != nil {
			t.Fatal(e)
		}
	}
	sources := []iceberg.DataFile{makeFile("p1", 0, iceberg.EntryContentPosDeletes, 1), makeFile("p2", 0, iceberg.EntryContentPosDeletes, 1)}
	var sourceSeq int64
	for _, d := range sources {
		tx := tbl.NewTransaction()
		if e = tx.NewRowDelta(nil).AddDeletes(d).Commit(ctx); e != nil {
			t.Fatal(e)
		}
		tbl, e = tx.Commit(ctx)
		if e != nil {
			t.Fatal(e)
		}
		sourceSeq = tbl.CurrentSnapshot().SequenceNumber
	}
	// Shared/foreign-bucket metadata must be carried without removal.
	other := makeFile("other", 1, iceberg.EntryContentPosDeletes, 3)
	tx := tbl.NewTransaction()
	if e = tx.NewRowDelta(nil).AddDeletes(other).Commit(ctx); e != nil {
		t.Fatal(e)
	}
	tbl, e = tx.Commit(ctx)
	if e != nil {
		t.Fatal(e)
	}
	before := tbl.CurrentSnapshot()
	scope := BucketScope{Snapshot: before.SnapshotID, SpecID: spec.ID(), Bucket: 0}
	if tc == "mixed-spec" {
		tx := tbl.NewTransaction()
		if e = tx.UpdateSpec(true).RemoveField("key_bucket").AddField("record_id", iceberg.BucketTransform{NumBuckets: 32}, "new_bucket").Commit(); e != nil {
			t.Fatal(e)
		}
		tbl, e = tx.Commit(ctx)
		if e != nil {
			t.Fatal(e)
		}
		spec = tbl.Spec()
		scope.SpecID = spec.ID()
		sources = []iceberg.DataFile{makeFile("p1", 0, iceberg.EntryContentPosDeletes, 1), makeFile("p2", 0, iceberg.EntryContentPosDeletes, 1)}
	}
	budgetState = &budget{limits: DefaultBudgets(), exclusive: map[string]bool{}}
	output := makeFile("new", 0, iceberg.EntryContentPosDeletes, 2)
	fio, _ := fs(ctx)
	if tc != "no-proof" {
		if e = fio.(iceio.WriteFileIO).WriteFile(output.FilePath(), []byte("x")); e != nil {
			t.Fatal(e)
		}
	}
	switch tc {
	case "missing":
		sources[0] = makeFile("absent", 0, iceberg.EntryContentPosDeletes, 1)
	case "forged-bucket":
		sources[0] = makeFile("other", 0, iceberg.EntryContentPosDeletes, 3)
	case "duplicate-output":
		output = sources[0]
	case "wrong-spec":
		scope.SpecID++
	case "stale":
		scope.Snapshot++
	}
	tx = tbl.NewTransaction()
	e = scopePositionDeleteRewrite(ctx, tx, &scope, sources, output, iceberg.Properties{operationProperty: "delete-job", scopeProperty: scope.key()})
	if e == nil {
		tbl, e = tx.Commit(ctx)
	}
	stats := budgetState.snapshot()
	if tc != "valid" {
		if e == nil {
			t.Fatal("unsafe commit accepted", tc)
		}
		return stats
	}
	if e != nil {
		t.Fatal(e)
	}
	manifests, e := tbl.CurrentSnapshot().Manifests(fio)
	if e != nil {
		t.Fatal(e)
	}
	seen := map[string]int64{}
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for entry, e := range m.Entries(fio, true) {
			if e != nil {
				t.Fatal(e)
			}
			seen[entry.DataFile().FilePath()] = entry.SequenceNum()
		}
	}
	if len(seen) != 2 || seen[output.FilePath()] != sourceSeq {
		t.Fatal("wrong live deletes/sequence", seen, sourceSeq)
	}
	if _, ok := seen[other.FilePath()]; !ok {
		t.Fatal("foreign delete lost")
	}
	// Previously pinned manifest list still references every original source.
	old, e := before.Manifests(fio)
	if e != nil {
		t.Fatal(e)
	}
	count := 0
	for _, m := range old {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for _, e := range m.Entries(fio, true) {
			if e != nil {
				t.Fatal(e)
			}
			count++
		}
	}
	if count != 3 {
		t.Fatal("held cut changed", count)
	}
	return stats
}
