package lakerecords

import (
	"context"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type ProjectionMetadataObjects interface {
	ListObjectVersions(context.Context, *s3.ListObjectVersionsInput, ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error)
	DeleteObjects(context.Context, *s3.DeleteObjectsInput, ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
}

// ProjectionMetadataCleaner removes at most one bounded page from the exclusive
// native metadata directory. The registrar must first prove all local/remote
// writers stopped and catalog unregister completed. No payload path is followed.
type ProjectionMetadataCleaner func(context.Context, string) (bool, error)

func projectionNativeLocation(artifact string) (string, error) {
	if !validProjectionArtifactLocation(artifact) {
		return "", ErrEvidence
	}
	u, _ := url.Parse(artifact)
	// Artifacts are inside the raw table's root. REST catalogs can forbid
	// overlapping table locations, so reserve a sibling of that TABLE, not a
	// subdirectory of the artifact. Each immutable artifact gets a distinct root.
	rawTable := path.Dir(path.Dir(path.Dir(u.Path)))
	if rawTable == "/" || rawTable == "." {
		return "", ErrEvidence
	}
	u.Path = path.Join(path.Dir(rawTable), "constructdb-prepared-"+hashString(artifact))
	return u.String(), nil
}

func NewProjectionMetadataCleaner(client ProjectionMetadataObjects, bucket string) (ProjectionMetadataCleaner, error) {
	if client == nil || bucket == "" {
		return nil, ErrEvidence
	}
	return func(ctx context.Context, artifact string) (bool, error) {
		location, err := projectionNativeLocation(artifact)
		if err != nil {
			return false, err
		}
		u, _ := url.Parse(location)
		if u.Host != bucket {
			return false, ErrEvidence
		}
		prefix := strings.TrimPrefix(u.Path, "/") + "/metadata/"
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		list := func(limit int32) (*s3.ListObjectVersionsOutput, error) {
			return client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(limit)})
		}
		page, err := list(128)
		if err != nil {
			return false, err
		}
		if page == nil || len(page.CommonPrefixes) != 0 || len(page.Versions)+len(page.DeleteMarkers) > 128 {
			return false, ErrEvidence
		}
		objects := make([]types.ObjectIdentifier, 0, len(page.Versions)+len(page.DeleteMarkers))
		identities := map[string]bool{}
		add := func(key, version *string) error {
			k, v := aws.ToString(key), aws.ToString(version)
			// Validate the entire page before issuing any deletion. Only files
			// immediately under this metadata directory are native-owned here.
			if !strings.HasPrefix(k, prefix) || path.Dir(k)+"/" != prefix || path.Clean(k) != k || strings.ContainsAny(k, "\\\x00\r\n") || v == "" || len(v) > 1024 || identities[k+"\x00"+v] {
				return ErrEvidence
			}
			identities[k+"\x00"+v] = true
			objects = append(objects, types.ObjectIdentifier{Key: key, VersionId: version})
			return nil
		}
		for _, item := range page.Versions {
			if err = add(item.Key, item.VersionId); err != nil {
				return false, err
			}
		}
		for _, item := range page.DeleteMarkers {
			if err = add(item.Key, item.VersionId); err != nil {
				return false, err
			}
		}
		if len(objects) == 0 {
			if aws.ToBool(page.IsTruncated) {
				return false, ErrEvidence
			}
			return true, nil
		}
		// Name exact versions, including "null" for unversioned keys. A normal
		// key-only delete would leave historical versions/delete markers behind.
		deleted, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)}})
		if err != nil {
			return false, err
		}
		if deleted == nil || len(deleted.Errors) != 0 {
			return false, ErrEvidence
		}
		// Do not trust a successful DELETE response as final absence. Starting
		// from the prefix each time also makes lost replies/partial pages safe.
		remaining, err := list(1)
		if err != nil {
			return false, err
		}
		if remaining == nil || len(remaining.CommonPrefixes) != 0 {
			return false, ErrEvidence
		}
		return len(remaining.Versions) == 0 && len(remaining.DeleteMarkers) == 0 && !aws.ToBool(remaining.IsTruncated), nil
	}, nil
}
