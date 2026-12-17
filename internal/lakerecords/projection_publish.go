package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ProjectionObjectWriter publishes only application-owned, previously reserved
// keys. Query identities must not write them; reclamation must honor reader pins.
// This is not protection against an administrator editing database files.
type ProjectionObjectWriter interface {
	ProjectionObjectHeaders
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(context.Context, *s3.UploadPartInput, ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
}

type projectionPublisher struct {
	client ProjectionObjectWriter
	bucket string
}

// WithProjectionObjectWriter replaces direct engine-to-bucket COPY for derived
// data files and root manifests. Raw API mutations keep their existing lifecycle.
func (s *Store) WithProjectionObjectWriter(client ProjectionObjectWriter, bucket string) (*Store, error) {
	if client == nil || bucket == "" {
		return nil, ErrEvidence
	}
	next := *s
	next.projectionPublisher = &projectionPublisher{client: client, bucket: bucket}
	return &next, nil
}

// writeProjectionObject stages one output on local disk, never in a Go byte
// slice. Only a successful validated COPY is uploaded. No direct S3 COPY fallback
// exists: a missing publisher fails closed. Ownership is reserved by the caller
// before this function; an unknown upload outcome remains owned for reclamation.
func (s *Store) writeProjectionObject(ctx context.Context, location string, write func(string) (int64, error)) (rows int64, resultErr error) {
	if s.projectionPublisher == nil {
		return 0, ErrEvidence
	}
	if _, err := s.projectionPublisher.key(location); err != nil {
		return 0, err
	}
	dir, err := os.MkdirTemp("", "constructdb-projection-")
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(dir)) }()
	file := filepath.Join(dir, "output.parquet")
	rows, err = write(file)
	if err != nil {
		return 0, err
	}
	if err = s.projectionPublisher.publish(ctx, location, file); err != nil {
		return 0, err
	}
	return rows, nil
}

func (p *projectionPublisher) key(location string) (string, error) {
	u, err := url.Parse(location)
	if err != nil || !validProjectionArtifactLocation(location) || u.Host != p.bucket || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return "", ErrEvidence
	}
	return strings.TrimPrefix(u.Path, "/"), nil
}

const projectionPartBytes int64 = 64 << 20
const projectionDigestKey = "constructdb-sha256"

func (p *projectionPublisher) publish(ctx context.Context, location, path string) error {
	key, err := p.key(location)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() <= 0 {
		return ErrEvidence
	}
	h := sha256.New()
	// Bound hashing memory and check cancellation between reads, including large
	// outputs. Multipart parts are file sections, not part-sized memory buffers.
	buf := make([]byte, 128<<10)
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		n, readErr := f.Read(buf)
		_, _ = h.Write(buf[:n])
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	return p.publishVerifiedBytes(ctx, key, f, st.Size(), h.Sum(nil))
}

// The caller owns the key and the exact seekable source. Keep a full-byte
// identity on both the single-request and multipart paths for lost replies.
func (p *projectionPublisher) publishVerifiedBytes(ctx context.Context, key string, source io.ReaderAt, size int64, sum []byte) error {
	if source == nil || key == "" || size <= 0 || len(sum) != sha256.Size {
		return ErrEvidence
	}
	digest := hex.EncodeToString(sum)
	metadata := map[string]string{projectionDigestKey: digest}
	var err error
	if size <= projectionPartBytes {
		_, err = p.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &p.bucket, Key: &key, Body: io.NewSectionReader(source, 0, size),
			ContentLength: aws.Int64(size), IfNoneMatch: aws.String("*"), Metadata: metadata,
			ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum)),
		})
	} else {
		err = p.multipart(ctx, key, source, size, metadata)
	}
	if err == nil {
		return nil
	}
	// Recover a lost successful response (or an identical retry), never adopt
	// an arbitrary existing object. The digest is our producer's full-byte hash,
	// not an ETag and not a publication/coverage certificate. Under the exclusive
	// ownership contract no other writer may forge these metadata or replace bytes.
	if ctx.Err() == nil {
		head, headErr := p.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &p.bucket, Key: &key})
		if headErr == nil && head != nil && aws.ToInt64(head.ContentLength) == size && head.Metadata[projectionDigestKey] == digest && aws.ToString(head.ETag) != "" {
			return nil
		}
	}
	return err
}

func (p *projectionPublisher) multipart(ctx context.Context, key string, source io.ReaderAt, size int64, metadata map[string]string) (resultErr error) {
	// Grow part size for very large individual files without growing Go memory.
	partSize := max(projectionPartBytes, (size-1)/10000+1)
	if partSize > 5<<30 {
		return ErrEvidence
	}
	created, err := p.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &p.bucket, Key: &key, Metadata: metadata, ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
	if err != nil {
		return err
	}
	if created == nil || aws.ToString(created.UploadId) == "" {
		return ErrEvidence
	}
	defer func() {
		if resultErr != nil {
			clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			// No object DELETE here: an ambiguous complete may already have won.
			_, abortErr := p.client.AbortMultipartUpload(clean, &s3.AbortMultipartUploadInput{Bucket: &p.bucket, Key: &key, UploadId: created.UploadId})
			resultErr = errors.Join(resultErr, abortErr)
		}
	}()
	var parts []types.CompletedPart
	for offset := int64(0); offset < size; offset += partSize {
		n := min(partSize, size-offset)
		number := int32(len(parts) + 1)
		part, err := p.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: &p.bucket, Key: &key, UploadId: created.UploadId, PartNumber: &number, ContentLength: &n, Body: io.NewSectionReader(source, offset, n), ChecksumAlgorithm: types.ChecksumAlgorithmSha256})
		if err != nil {
			return err
		}
		if part == nil || aws.ToString(part.ETag) == "" || aws.ToString(part.ChecksumSHA256) == "" {
			return ErrEvidence
		}
		parts = append(parts, types.CompletedPart{PartNumber: &number, ETag: part.ETag, ChecksumSHA256: part.ChecksumSHA256})
	}
	_, err = p.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: &p.bucket, Key: &key, UploadId: created.UploadId, IfNoneMatch: aws.String("*"), MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	return err
}
