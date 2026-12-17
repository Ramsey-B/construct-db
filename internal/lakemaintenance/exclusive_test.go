package lakemaintenance

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/google/uuid"
	"gocloud.dev/blob/memblob"
)

func TestExclusiveOutputProvenance(t *testing.T) {
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	t.Cleanup(func() { bucket.Close() })
	cloud := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("fixture", "s3"))
	b := &budget{limits: DefaultBudgets(), exclusive: make(map[string]bool)}
	fs := boundedIO{IO: cloud, ctx: ctx, b: b}
	path := "s3://fixture/output.parquet"
	w, err := fs.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write([]byte("original")); err != nil {
		t.Fatal(err)
	}
	if fs.ExclusiveRewriteOutput(path) {
		t.Fatal("unclosed output trusted")
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if !fs.ExclusiveRewriteOutput(path) || fs.ExclusiveRewriteOutput("s3://fixture/forged.parquet") {
		t.Fatal("invalid provenance")
	}
	// Independent job cannot replace a prior output, even if Create itself is lazy.
	other := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: DefaultBudgets(), exclusive: make(map[string]bool)}}
	w, err = other.Create(path)
	if err == nil {
		_, writeErr := w.Write([]byte("overwrite"))
		closeErr := w.Close()
		if writeErr == nil && closeErr == nil {
			t.Fatal("conditional creation overwrote existing file")
		}
	}
	if other.ExclusiveRewriteOutput(path) {
		t.Fatal("failed creation trusted")
	}
	r, err := cloud.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil || string(got) != "original" {
		t.Fatal("original changed", err, string(got))
	}
	// A failed/budget-truncated output must never supply provenance.
	b.limits.WriteBytes = b.snapshot().WriteBytes
	w, err = fs.Create("s3://fixture/truncated.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write([]byte("bad")); err == nil {
		t.Fatal("budget not applied")
	}
	w.Close()
	if fs.ExclusiveRewriteOutput("s3://fixture/truncated.parquet") {
		t.Fatal("truncated output trusted")
	}
}

func TestExclusiveOutputMinIO(t *testing.T) {
	if os.Getenv("LAKE_EXCLUSIVE_S3") != "1" {
		t.Skip("isolated MinIO qualification only")
	}
	for _, size := range []int{8, 17 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) { testExclusiveMinIOSize(t, size) })
	}
}

func testExclusiveMinIOSize(t *testing.T, size int) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	path := "s3://lake-preflight/exclusive-provenance/" + uuid.NewString() + "/output.parquet"
	cloud, err := iceio.LoadFS(ctx, iceberg.Properties{"s3.endpoint": "http://minio:9000", "s3.region": "us-east-1", "s3.access-key-id": "lake-local", "s3.secret-access-key": "lake-local-test-password", "s3.force-virtual-addressing": "false"}, path)
	if err != nil {
		t.Fatal(err)
	}
	first := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: DefaultBudgets(), exclusive: make(map[string]bool)}}
	second := boundedIO{IO: cloud, ctx: ctx, b: &budget{limits: DefaultBudgets(), exclusive: make(map[string]bool)}}
	// Both writers are opened before either uploads: a HEAD-based check alone
	// would race. The actual conditional upload must allow exactly one close.
	a, err := first.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	b, err := second.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Repeat([]byte("a"), size)
	if _, err = a.Write(original); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Write(bytes.Repeat([]byte("b"), size)); err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if err = b.Close(); err == nil {
		t.Fatal("MinIO allowed duplicate conditional upload")
	}
	if !first.ExclusiveRewriteOutput(path) || second.ExclusiveRewriteOutput(path) {
		t.Fatal("incorrect provenance")
	}
	r, err := cloud.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil || !bytes.Equal(got, original) {
		t.Fatal("original overwritten", err)
	}
	t.Logf("retained atomic-create test object %s", path)
}
