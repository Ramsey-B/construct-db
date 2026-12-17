package lakerecords

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/queryspec"
)

type projectionHeaderFunc func(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)

func (f projectionHeaderFunc) HeadObject(ctx context.Context, in *s3.HeadObjectInput, opts ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return f(ctx, in, opts...)
}

func TestProjectionArtifactReceipts(t *testing.T) {
	snapshot := TableSnapshot{MetadataLocation: "s3://bucket/table/metadata/v1.metadata.json"}
	location, err := artifactLocation(snapshot, hashString("layout"))
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	version, etag := "v1", "etag"
	var headErr error
	inspect, err := NewProjectionArtifactReceipts(projectionHeaderFunc(func(ctx context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok || aws.ToString(in.Bucket) != "bucket" {
			t.Fatal("unbounded/wrong bucket inspection")
		}
		return &s3.HeadObjectOutput{ContentLength: aws.Int64(12), ETag: aws.String(etag), VersionId: aws.String(version)}, headErr
	}), "bucket")
	if err != nil {
		t.Fatal(err)
	}
	files := []queryspec.ArtifactFile{{Location: location, RowCount: 0}}
	first, err := inspect(context.Background(), files)
	if err != nil || len(first) != 1 || first[0].Source != location || first[0].Rows != 0 || first[0].VersionID != "v1" {
		t.Fatal(first, err)
	}
	version = "v2"
	second, err := inspect(context.Background(), files)
	if err != nil || second[0].Digest == first[0].Digest {
		t.Fatal("version not bound to receipt", err)
	}
	before := calls
	for _, bad := range [][]queryspec.ArtifactFile{nil, make([]queryspec.ArtifactFile, 129), {files[0], files[0]}, {{Location: "s3://other/wrong.parquet"}}, {{Location: location, RowCount: -1}}} {
		if _, err = inspect(context.Background(), bad); !errors.Is(err, ErrEvidence) {
			t.Fatal("bad page accepted", err)
		}
	}
	if calls != before {
		t.Fatal("invalid page performed bucket I/O")
	}
	etag = ""
	if _, err = inspect(context.Background(), files); !errors.Is(err, ErrEvidence) {
		t.Fatal("missing identity accepted", err)
	}
	headErr = errors.New("object unavailable")
	if out, err := inspect(context.Background(), files); !errors.Is(err, headErr) || out != nil {
		t.Fatal("HEAD failure returned usable receipts", err)
	}
}
