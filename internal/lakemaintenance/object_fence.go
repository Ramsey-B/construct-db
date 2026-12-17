package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// Object identities are captured while the authority still excludes publication,
// BEFORE metadata expiration. Neither a path nor an ETag is a deletion fence.
type ObjectVersion struct {
	Path, VersionID string
}
type ObjectBinding struct {
	Store, Selection string
	Objects          []ObjectVersion
}
type ObjectRequest struct {
	MetadataLocation, Selection string
	Paths                       []string
	Binding                     *ObjectBinding
	Index                       *int
	Count                       int
	ManifestGraph               bool
	Rotation                    *metadataRotation `json:",omitempty"`
}

const maxObjectBindings = 2048

// ErrPermitRefused is an explicit decision from the parent before any
// checkpoint commit. Timeouts and generic negative replies are ambiguous.
var ErrPermitRefused = errors.New("parent refused uncommitted maintenance output")
var ErrDiscardFailed = errors.New("unpublished maintenance output cleanup incomplete")

const attemptMetadata = "constructdb-rewrite-attempt"

// No catalog mutation can follow a refused permit. The only possible
// targets are conditional creations acknowledged in this process. Never
// follow paths from a manifest, a caller, or a bucket listing for rollback.
func discardUnpublished(ctx context.Context, c Config, metadata string, b *budget) error {
	if c.PreparedCommit != "" || c.LegacyRecovery || b.attemptID == "" {
		return ErrConflict
	}
	b.mu.Lock()
	var names []string
	for name, created := range b.exclusive {
		if created {
			names = append(names, name)
		}
	}
	b.mu.Unlock()
	if len(names) > 256 {
		return ErrBudget
	}
	sort.Strings(names)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client, err := objectClient(ctx, c)
	if err != nil {
		return err
	}
	targets := make([]s3.HeadObjectInput, 0, len(names))
	for _, name := range names {
		u, err := rewriteOutputPath(metadata, name)
		if err != nil {
			return err
		}
		target := s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))}
		head, err := client.HeadObject(ctx, &target)
		if err != nil {
			return err
		}
		if head == nil || head.Metadata[attemptMetadata] != b.attemptID || aws.ToBool(head.DeleteMarker) ||
			aws.ToString(head.VersionId) == "" || *head.VersionId == "null" {
			return ErrConflict
		}
		target.VersionId = head.VersionId
		targets = append(targets, target)
	}
	for i := range targets {
		if err := deleteAndVerify(ctx, client, &targets[i]); err != nil {
			return err
		}
	}
	return nil
}

type ProjectionArtifactRequest struct {
	Location string
}

func projectionArtifactPath(location string) (*url.URL, error) {
	u, err := url.Parse(location)
	if err != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		u.RawPath != "" || u.ForceQuery || path.Clean(u.Path) != u.Path || len(location) > 4096 ||
		!(strings.HasSuffix(path.Dir(u.Path), "/jsonstorage-projection-artifacts/scalar-projection-artifact-v1") ||
			strings.HasSuffix(path.Dir(u.Path), "/jsonstorage-projection-artifacts/typed-projection-artifact-v2")) ||
		!regexp.MustCompile(`^[1-9][0-9]*-[0-9a-f]{16}-[0-9a-f]{16}\.parquet$`).MatchString(path.Base(u.Path)) ||
		u.String() != location || strings.ContainsAny(u.Path, "\\\x00\r\n") {
		return nil, errors.New("invalid projection artifact path")
	}
	return u, nil
}

// ObjectStoreID intentionally excludes credentials. Changing the endpoint or
// region requires a new preparation, not replay against another storage system.
func ObjectStoreID(endpoint, region string) string {
	b, _ := json.Marshal([]string{endpoint, region})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (r ObjectRequest) objectPath(file string) (*url.URL, error) {
	return managedObjectPath(r.MetadataLocation, file, r.ManifestGraph, r.ManifestGraph && r.Rotation != nil)
}

// Refused rewrites also own direct Avro siblings, subject to the attempt fence.
func rewriteOutputPath(metadata, file string) (*url.URL, error) {
	return managedObjectPath(metadata, file, true, false)
}

func managedObjectPath(metadata, file string, allowAvro, allowHistory bool) (*url.URL, error) {
	m, me := url.Parse(metadata)
	f, fe := url.Parse(file)
	if me != nil || fe != nil || m.Scheme != "s3" || f.Scheme != "s3" || m.Host == "" || f.Host != m.Host || m.User != nil || f.User != nil || m.RawQuery != "" || f.RawQuery != "" || m.Fragment != "" || f.Fragment != "" || m.RawPath != "" || f.RawPath != "" || m.ForceQuery || f.ForceQuery || path.Clean(m.Path) != m.Path || path.Clean(f.Path) != f.Path || path.Base(path.Dir(m.Path)) != "metadata" || len(file) > 4096 {
		return nil, errors.New("invalid table-local payload path")
	}
	if m.String() != metadata || f.String() != file || strings.ContainsAny(m.Path+f.Path, "\\\x00\r\n") {
		return nil, errors.New("noncanonical object path")
	}
	payload := strings.HasPrefix(f.Path, path.Dir(path.Dir(m.Path))+"/data/") && strings.HasSuffix(f.Path, ".parquet")
	avro := allowAvro && path.Dir(f.Path) == path.Dir(m.Path) && strings.HasSuffix(f.Path, ".avro") && f.Path != m.Path
	history := allowHistory && path.Dir(f.Path) == path.Dir(m.Path) && f.Path != m.Path && strings.HasSuffix(f.Path, ".metadata.json")
	if !payload && !avro && !history {
		return nil, errors.New("unexpected table object")
	}
	return f, nil
}

func standardAWSS3Endpoint(u *url.URL, region string) bool {
	if u.Scheme != "https" || u.Host != u.Hostname() || u.Path != "" {
		return false
	}
	return u.Hostname() == "s3."+region+".amazonaws.com" || u.Hostname() == "s3."+region+".amazonaws.com.cn"
}

func objectClient(ctx context.Context, c Config) (*s3.Client, error) {
	return objectClientTimeout(ctx, c, 5*time.Second)
}

func objectClientTimeout(ctx context.Context, c Config, timeout time.Duration) (*s3.Client, error) {
	u, err := url.Parse(c.S3Endpoint)
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || c.S3Region == "" || (c.S3Key == "") != (c.S3Secret == "") {
		return nil, errors.New("explicit object store configuration required")
	}
	httpClient := &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if c.S3Key != "" {
		return s3.New(s3.Options{BaseEndpoint: aws.String(c.S3Endpoint), Region: c.S3Region, UsePathStyle: true,
			Credentials:      credentials.NewStaticCredentialsProvider(c.S3Key, c.S3Secret, ""),
			RetryMaxAttempts: 1, HTTPClient: httpClient,
		}), nil
	}
	// Only the canonical regional AWS endpoint may obtain credentials from the
	// standard SDK chain. This lets EC2/ECS roles work without forwarding static
	// keys while preventing role credentials from being sent to a custom host.
	if !standardAWSS3Endpoint(u, c.S3Region) {
		return nil, errors.New("explicit object store configuration required")
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(c.S3Region), awsconfig.WithHTTPClient(httpClient))
	if err != nil {
		return nil, err
	}
	return s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.UsePathStyle = true
		options.RetryMaxAttempts = 1
	}), nil
}

func validObjectRequest(r ObjectRequest) bool {
	_, err := hex.DecodeString(r.Selection)
	if err != nil || len(r.Selection) != 64 || len(r.Paths) > maxObjectBindings {
		return false
	}
	if r.Rotation != nil && (!r.ManifestGraph || !r.Rotation.validObjects(r.Paths)) {
		return false
	}
	for i, p := range r.Paths {
		if _, err := r.objectPath(p); err != nil || i > 0 && r.Paths[i-1] >= p {
			return false
		}
	}
	return true
}

// BindObjects never changes bucket configuration and refuses null versions.
// Empty candidates still require a versioned bucket, making capability explicit.
func BindObjects(ctx context.Context, c Config, r ObjectRequest) (ObjectBinding, error) {
	var out ObjectBinding
	if !validObjectRequest(r) || r.Binding != nil || r.Index != nil || r.Count != 0 {
		return out, errors.New("invalid object binding request")
	}
	meta, err := url.Parse(r.MetadataLocation)
	if err != nil || meta.Scheme != "s3" || meta.Host == "" {
		return out, errors.New("invalid metadata location")
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	v, err := client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(meta.Host)})
	if err != nil {
		return out, err
	}
	if v.Status != types.BucketVersioningStatusEnabled {
		return out, errors.New("physical cleanup requires enabled bucket versioning")
	}
	bound := ObjectBinding{Store: ObjectStoreID(c.S3Endpoint, c.S3Region), Selection: r.Selection,
		Objects: make([]ObjectVersion, len(r.Paths))}
	// A large field-value snapshot can own hundreds of files. Bind them under a
	// small fixed worker pool so the operation remains viable against regional
	// S3 latency without making request concurrency proportional to file count.
	jobs := make(chan int)
	workers := 16
	if len(r.Paths) < workers {
		workers = len(r.Paths)
	}
	var wait sync.WaitGroup
	var once sync.Once
	var bindErr error
	for worker := 0; worker < workers; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := range jobs {
				u, _ := r.objectPath(r.Paths[i])
				head, headErr := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
				id := ""
				if headErr == nil && head == nil {
					headErr = errors.New("object HEAD returned no response")
				}
				if headErr == nil {
					id = aws.ToString(head.VersionId)
				}
				if headErr == nil && (id == "" || id == "null" || len(id) > 1024 || aws.ToBool(head.DeleteMarker)) {
					headErr = errors.New("object lacks a non-null version fence")
				}
				if headErr != nil {
					once.Do(func() { bindErr = headErr; cancel() })
					continue
				}
				bound.Objects[i] = ObjectVersion{r.Paths[i], id}
			}
		}()
	}
send:
	for i := range r.Paths {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wait.Wait()
	if bindErr != nil {
		return out, bindErr
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	// Binding must also fit the later delete frame (which includes identities),
	// not merely the smaller HEAD request. Refuse before granting capability.
	r.Binding = &bound
	last := len(bound.Objects) - 1
	r.Index = &last
	if wire, err := json.Marshal(r); err != nil || len(wire) > 2<<20 {
		return out, errors.New("frozen object delete frame exceeds budget")
	}
	return bound, nil
}

// DeleteObjects verifies a bounded consecutive range of the frozen binding.
// The control authority must persist the binding before expiration and dispatch
// only after verified expiration/release. All deletes name a frozen version;
// retries and already-dispatched requests cannot target a later version at a key.
// A successful HTTP DELETE alone is insufficient: verify that exact version is gone.
func DeleteObjects(ctx context.Context, c Config, r ObjectRequest) error {
	if !validObjectRequest(r) || r.Binding == nil || r.Binding.Selection != r.Selection || r.Binding.Store != ObjectStoreID(c.S3Endpoint, c.S3Region) ||
		len(r.Binding.Objects) != len(r.Paths) || r.Index == nil || *r.Index < 0 ||
		r.Count < 1 || r.Count > 16 || *r.Index > len(r.Paths)-r.Count {
		return errors.New("invalid frozen object binding")
	}
	for i, o := range r.Binding.Objects {
		if o.Path != r.Paths[i] || o.VersionID == "" || o.VersionID == "null" || len(o.VersionID) > 1024 {
			return errors.New("invalid object version fence")
		}
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	remove := func(o ObjectVersion) error {
		u, _ := r.objectPath(o.Path)
		return deleteAndVerify(ctx, client, &s3.HeadObjectInput{
			Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/")), VersionId: aws.String(o.VersionID),
		})
	}
	targets := r.Binding.Objects[*r.Index : *r.Index+r.Count]
	if !r.ManifestGraph || len(targets) == 1 {
		for _, o := range targets {
			if err := remove(o); err != nil {
				return err
			}
		}
		return nil
	}
	// Independent immutable versions. Join every in-flight request before
	// returning. A partial failure leaves the entire range unacknowledged.
	var wg sync.WaitGroup
	var failures [4]error
	for i := range min(len(targets), len(failures)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := i; j < len(targets); j += len(failures) {
				if err := remove(targets[j]); err != nil {
					failures[i] = err
					cancel()
					return
				}
			}
		}()
	}
	wg.Wait()
	return errors.Join(failures[:]...)
}

func missingObject(err error, versioned bool) bool {
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "NotFound" || api.ErrorCode() == "NoSuchKey" || versioned && api.ErrorCode() == "NoSuchVersion")
}

func deleteAndVerify(ctx context.Context, client *s3.Client, target *s3.HeadObjectInput) error {
	if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: target.Bucket, Key: target.Key, VersionId: target.VersionId}); err != nil {
		return errors.Join(ErrUnknown, err)
	}
	if _, err := client.HeadObject(ctx, target); !missingObject(err, target.VersionId != nil) {
		return errors.Join(ErrUnknown, errors.New("deleted object absence not verified"), err)
	}
	return nil
}

// DeleteProjectionArtifact removes one unique immutable sidecar key. Unlike an
// Iceberg data key, this key is never reused, so exact-key absence is its fence.
// The durable control plane proves it is neither current nor query-pinned before
// dispatch; this executor independently refuses every other path family.
func DeleteProjectionArtifact(ctx context.Context, c Config, r ProjectionArtifactRequest) error {
	u, err := projectionArtifactPath(r.Location)
	if err != nil {
		return err
	}
	client, err := objectClient(ctx, c)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Only projection names are unique and never reused. An unqualified
	// DELETE on a versioned bucket would merely hide the bytes behind a
	// marker. Bind the visible generation and verify that same target.
	// Never enumerate or sweep historical versions on a retry.
	target := &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))}
	head, err := client.HeadObject(ctx, target)
	if missingObject(err, false) {
		return nil
	}
	if err != nil {
		return errors.Join(ErrUnknown, err)
	}
	if aws.ToBool(head.DeleteMarker) || head.VersionId != nil && (len(*head.VersionId) == 0 || len(*head.VersionId) > 1024) {
		return errors.New("invalid projection object version")
	}
	target.VersionId = head.VersionId
	if err = deleteAndVerify(ctx, client, target); err != nil {
		return err
	}
	if target.VersionId != nil {
		// Keep the original key-absence postcondition as well.
		target.VersionId = nil
		if _, err = client.HeadObject(ctx, target); !missingObject(err, false) {
			return errors.Join(ErrUnknown, errors.New("projection artifact still visible"), err)
		}
	}
	return nil
}
