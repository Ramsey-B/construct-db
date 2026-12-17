package lakerecords

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/queryspec"
)

type ProjectionObjectHeaders interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
}

// NewProjectionArtifactReceipts binds a bounded page to exact bucket identities.
// Digest is a receipt hash, not a claim to have read/hash-verified the payload.
// The native registrar independently checks identity and compatible footers.
func NewProjectionArtifactReceipts(client ProjectionObjectHeaders, bucket string) (ProjectionArtifactReceipts, error) {
	if client == nil || bucket == "" {
		return nil, ErrEvidence
	}
	return func(ctx context.Context, files []queryspec.ArtifactFile) ([]BulkRegistrationFile, error) {
		if len(files) == 0 || len(files) > 128 {
			return nil, ErrEvidence
		}
		keys := make([]string, len(files))
		seen := make(map[string]bool, len(files))
		for i, f := range files {
			u, err := url.Parse(f.Location)
			if err != nil || !validProjectionArtifactLocation(f.Location) || u.Host != bucket || f.RowCount < 0 || seen[f.Location] {
				return nil, ErrEvidence
			}
			seen[f.Location] = true
			keys[i] = strings.TrimPrefix(u.Path, "/")
		}
		out := make([]BulkRegistrationFile, len(files))
		for i, f := range files {
			turn, cancel := context.WithTimeout(ctx, 5*time.Second)
			h, err := client.HeadObject(turn, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(keys[i])})
			cancel()
			if err != nil {
				return nil, err
			}
			if h == nil || aws.ToInt64(h.ContentLength) <= 0 || aws.ToString(h.ETag) == "" {
				return nil, ErrEvidence
			}
			out[i] = BulkRegistrationFile{Source: f.Location, Rows: f.RowCount, Bytes: aws.ToInt64(h.ContentLength), ETag: aws.ToString(h.ETag), VersionID: aws.ToString(h.VersionId)}
			b, _ := json.Marshal(out[i])
			out[i].Digest = hashString(string(b))
		}
		return out, nil
	}, nil
}
