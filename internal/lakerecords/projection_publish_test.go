package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

var errPublishConflict = errors.New("conditional create conflict")
var errPublishLost = errors.New("upload reply lost")

type projectionUploadFake struct {
	ProjectionObjectWriter
	mu                             sync.Mutex
	objects                        map[string]*s3.HeadObjectOutput
	lost, failPart                 bool
	aborts, puts, completes, parts int
	metadata                       map[string]string
	size                           int64
}

func (f *projectionUploadFake) store(key string, size int64, metadata map[string]string) error {
	if f.objects == nil {
		f.objects = map[string]*s3.HeadObjectOutput{}
	}
	if f.objects[key] != nil {
		return errPublishConflict
	}
	f.objects[key] = &s3.HeadObjectOutput{ContentLength: &size, Metadata: metadata, ETag: aws.String("etag")}
	if f.lost {
		return errPublishLost
	}
	return nil
}

func (f *projectionUploadFake) PutObject(ctx context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.puts++
	if aws.ToString(in.IfNoneMatch) != "*" {
		return nil, ErrEvidence
	}
	h := sha256.New()
	n, err := io.Copy(h, in.Body)
	if err != nil {
		return nil, err
	}
	if n != aws.ToInt64(in.ContentLength) || hex.EncodeToString(h.Sum(nil)) != in.Metadata[projectionDigestKey] || aws.ToString(in.ChecksumSHA256) != base64.StdEncoding.EncodeToString(h.Sum(nil)) {
		return nil, ErrEvidence
	}
	return &s3.PutObjectOutput{}, f.store(aws.ToString(in.Key), n, in.Metadata)
}

func (f *projectionUploadFake) HeadObject(ctx context.Context, in *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := f.objects[aws.ToString(in.Key)]
	if h == nil {
		return nil, os.ErrNotExist
	}
	return h, nil
}

func (f *projectionUploadFake) CreateMultipartUpload(ctx context.Context, in *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	if in.ChecksumAlgorithm != types.ChecksumAlgorithmSha256 {
		return nil, ErrEvidence
	}
	f.metadata, f.size = in.Metadata, 0
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("upload")}, nil
}

func (f *projectionUploadFake) UploadPart(ctx context.Context, in *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	f.parts++
	if f.failPart {
		return nil, errPublishLost
	}
	if in.ChecksumAlgorithm != types.ChecksumAlgorithmSha256 {
		return nil, ErrEvidence
	}
	h := sha256.New()
	n, err := io.Copy(h, in.Body)
	if err != nil || n != aws.ToInt64(in.ContentLength) {
		return nil, errors.Join(ErrEvidence, err)
	}
	f.size += n
	return &s3.UploadPartOutput{ETag: aws.String(fmt.Sprint(in.PartNumber)), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(h.Sum(nil)))}, nil
}

func (f *projectionUploadFake) CompleteMultipartUpload(ctx context.Context, in *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.completes++
	for _, part := range in.MultipartUpload.Parts {
		if aws.ToString(part.ChecksumSHA256) == "" {
			return nil, ErrEvidence
		}
	}
	if aws.ToString(in.IfNoneMatch) != "*" || len(in.MultipartUpload.Parts) != f.parts {
		return nil, ErrEvidence
	}
	return &s3.CompleteMultipartUploadOutput{}, f.store(aws.ToString(in.Key), f.size, f.metadata)
}

func (f *projectionUploadFake) AbortMultipartUpload(ctx context.Context, in *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.aborts++
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &s3.AbortMultipartUploadOutput{}, nil
}

func TestProjectionConditionalPublication(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "out.parquet")
	if err := os.WriteFile(file, []byte("validated bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost=%t", lost), func(t *testing.T) {
			f := &projectionUploadFake{lost: lost}
			p := &projectionPublisher{client: f, bucket: "bucket"}
			location := "s3://bucket/prepared/output.parquet"
			for i := 0; i < 2; i++ {
				if err := p.publish(ctx, location, file); err != nil {
					t.Fatal(err)
				}
			}
			// An identical retry is safe, a same-length different output is not.
			other := filepath.Join(t.TempDir(), "other.parquet")
			if err := os.WriteFile(other, []byte("different bytes"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := p.publish(ctx, location, other); !errors.Is(err, errPublishConflict) {
				t.Fatal("collision adopted", err)
			}
			for _, bad := range []string{"s3://other/out.parquet", "file:///out.parquet", "s3://bucket/out.parquet?versionId=x"} {
				if err := p.publish(ctx, bad, file); !errors.Is(err, ErrEvidence) {
					t.Fatal("foreign target accepted", err)
				}
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			before := f.puts
			if err := p.publish(cancelled, location, file); !errors.Is(err, context.Canceled) || f.puts != before {
				t.Fatal("cancellation uploaded", err)
			}
		})
	}
}

func TestProjectionPublicationStagesValidatedFiles(t *testing.T) {
	ctx := context.Background()
	db := stageTestDB(t)
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	_, _, source := projectionExecutionFixture(t, db, layout, []string{`{"n":17}`}, 1, "c")
	f := &projectionUploadFake{}
	s, err := (&Store{}).WithProjectionObjectWriter(f, "bucket")
	if err != nil {
		t.Fatal(err)
	}
	location := "s3://bucket/prepared/output.parquet"
	var local string
	write := func(path string) (int64, error) {
		local = path
		return writeScalarArtifact(ctx, db, source, nil, path, layout)
	}
	n, err := s.writeProjectionObject(ctx, location, write)
	if err != nil || n != 1 || f.puts != 1 {
		t.Fatal("validated publication", n, err)
	}
	if _, err := os.Stat(filepath.Dir(local)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("staging leaked", err)
	}
	if _, err := db.Exec("UPDATE " + source + " SET p_0001=18"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.writeProjectionObject(ctx, location, write); !errors.Is(err, ErrEvidence) || f.puts != 1 {
		t.Fatal("invalid data uploaded", err)
	}
	if _, err := os.Stat(filepath.Dir(local)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed staging leaked", err)
	}
	if _, err := (&Store{}).writeProjectionObject(ctx, location, write); !errors.Is(err, ErrEvidence) {
		t.Fatal("missing publisher accepted", err)
	}
}

func TestProjectionConditionalMultipart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "large.parquet")
	out, err := os.Create(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Truncate(projectionPartBytes + 17); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                   string
		lost, fail             bool
		abort, complete, parts int
	}{
		{"success", false, false, 0, 1, 2}, {"lost_complete", true, false, 1, 1, 2}, {"failed_part", false, true, 1, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &projectionUploadFake{lost: tc.lost, failPart: tc.fail}
			p := &projectionPublisher{client: f, bucket: "bucket"}
			err := p.publish(context.Background(), "s3://bucket/large.parquet", file)
			if (err != nil) != tc.fail || f.aborts != tc.abort || f.completes != tc.complete || f.parts != tc.parts || f.puts != 0 {
				t.Fatal("multipart outcome", err, f)
			}
		})
	}
}
