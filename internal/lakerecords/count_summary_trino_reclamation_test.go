package lakerecords

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/execution/trino"
)

// Reuses the 513-source lifecycle oracle, including active current/historical
// readers, lost purge reply and restart on every cleanup turn. Object-store IO
// here observes deletion; only the production native catalog path deletes files.
func TestTrinoSummaryPhysicalReclamation(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_TEST_OBJECTS") == "" || os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT") == "" || os.Getenv("COUNT_TASK_CATALOG_ENDPOINT") == "" || os.Getenv("COUNT_TASK_CONTROL_TEST") != "1" {
		t.Skip("requires explicit isolated Trino/catalog/control/MinIO endpoints")
	}
	TestTrinoSummaryScopeBeyondInlineBudget(t)
}

type reclamationObject struct {
	Bytes int64
	ETag  string
}
type trinoPhysicalReclamation struct {
	t         *testing.T
	ctx       context.Context
	client    *s3.Client
	tablesURL string
	retired   map[string]map[string]reclamationObject
	protected map[string]map[string]reclamationObject
	orphan    bool
}

func newTrinoPhysicalReclamation(t *testing.T, ctx context.Context, tablesURL string, current PublishedCountSummaryProjection) *trinoPhysicalReclamation {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	if endpoint == "" {
		return nil
	}
	c := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "count-task-test", SecretAccessKey: "count-task-local-test"}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(endpoint); o.UsePathStyle = true })
	versioning, err := c.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String("trino-summary")})
	if err != nil || versioning.Status != "" {
		t.Fatalf("physical-byte gate requires an unversioned fixture bucket: %v %v", versioning, err)
	}
	r := &trinoPhysicalReclamation{t: t, ctx: ctx, client: c, tablesURL: tablesURL, retired: map[string]map[string]reclamationObject{}, protected: map[string]map[string]reclamationObject{}}
	for _, table := range []string{current.ValuesTable, current.FieldsTable} {
		prefix := r.location(table, "")
		r.protected[prefix] = r.objects(prefix)
		if len(r.protected[prefix]) == 0 {
			t.Fatal("protected table had no physical objects")
		}
	}
	return r
}

func (r *trinoPhysicalReclamation) location(table, id string) string {
	r.t.Helper()
	var doc struct {
		Metadata struct {
			UUID     string `json:"table-uuid"`
			Location string `json:"location"`
		} `json:"metadata"`
	}
	u, err := url.Parse(r.tablesURL)
	if err != nil {
		r.t.Fatal(err)
	}
	if err = json.Unmarshal(countInventoryHTTP(r.t, u.Scheme+"://"+u.Host, "GET", u.Path+"/"+table, nil), &doc); err != nil {
		r.t.Fatal(err)
	}
	location, err := url.Parse(doc.Metadata.Location)
	if err != nil || location == nil {
		r.t.Fatal("invalid private table location", err)
	}
	// The qualified Trino profile chooses <table>-<random hex>, independent of
	// the Iceberg UUID. Bind both the REST UUID and this exact table-local root.
	suffix := strings.TrimPrefix(location.Path, "/"+table+"-")
	random, suffixErr := hex.DecodeString(suffix)
	if location.Scheme != "s3" || location.Host != "trino-summary" || location.User != nil || location.RawQuery != "" || location.Fragment != "" || doc.Metadata.UUID == "" || (id != "" && doc.Metadata.UUID != id) || suffixErr != nil || len(random) != 16 {
		r.t.Fatalf("unexpected private table location: %s", doc.Metadata.Location)
	}
	return strings.TrimPrefix(location.Path, "/") + "/"
}

// Finite test-only inventory: never enumerate a bucket or tenant root. This is
// not a new production file-plane/delete mechanism or corpus-sized manifest.
func (r *trinoPhysicalReclamation) objects(prefix string) map[string]reclamationObject {
	r.t.Helper()
	out := map[string]reclamationObject{}
	var token *string
	for page := 0; page < 16; page++ {
		v, err := r.client.ListObjectsV2(r.ctx, &s3.ListObjectsV2Input{Bucket: aws.String("trino-summary"), Prefix: aws.String(prefix), MaxKeys: aws.Int32(128), ContinuationToken: token})
		if err != nil {
			r.t.Fatal(err)
		}
		for _, o := range v.Contents {
			key := aws.ToString(o.Key)
			if !strings.HasPrefix(key, prefix) || o.Size == nil || o.ETag == nil {
				r.t.Fatal("invalid scoped object result")
			}
			out[key] = reclamationObject{Bytes: *o.Size, ETag: *o.ETag}
		}
		if !aws.ToBool(v.IsTruncated) {
			return out
		}
		if v.NextContinuationToken == nil || aws.ToString(v.NextContinuationToken) == aws.ToString(token) {
			r.t.Fatal("invalid object continuation")
		}
		token = v.NextContinuationToken
	}
	r.t.Fatal("small reclamation fixture exceeded object inventory budget")
	return nil
}

func (r *trinoPhysicalReclamation) capture(out trino.SummaryOwnedOutput, id string) {
	r.t.Helper()
	prefix := r.location(out.Table.Table, id)
	if _, protected := r.protected[prefix]; protected {
		r.t.Fatal("serving prefix targeted")
	}
	if !r.orphan {
		// Simulate one unregistered upload INSIDE this retired table's exact root.
		// Native purge, not this test client, must reclaim it with the table.
		_, err := r.client.PutObject(r.ctx, &s3.PutObjectInput{Bucket: aws.String("trino-summary"), Key: aws.String(prefix + "unregistered-reclamation-probe.bin"), Body: bytes.NewReader([]byte("disposable unregistered test upload"))})
		if err != nil {
			r.t.Fatal(err)
		}
		r.orphan = true
	}
	r.retired[prefix] = r.objects(prefix)
	if len(r.retired[prefix]) == 0 {
		r.t.Fatal("retired output had no physical objects before purge")
	}
}

func (r *trinoPhysicalReclamation) verify() {
	r.t.Helper()
	started := time.Now()
	deadline := started.Add(45 * time.Second)
	for {
		remaining := 0
		for prefix := range r.retired {
			remaining += len(r.objects(prefix))
		}
		for prefix, before := range r.protected {
			if !reflect.DeepEqual(before, r.objects(prefix)) {
				r.t.Fatal("native purge changed protected serving objects")
			}
		}
		if remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("native catalog purge accepted but %d objects remain after 45s; inspect catalog task/retention state", remaining)
		}
		select {
		case <-r.ctx.Done():
			r.t.Fatal(r.ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	objects, parquet := 0, 0
	var reclaimed int64
	for _, inventory := range r.retired {
		for key, o := range inventory {
			objects++
			reclaimed += o.Bytes
			if strings.HasSuffix(key, ".parquet") {
				parquet++
			}
		}
	}
	if objects == 0 || parquet == 0 || reclaimed == 0 || !r.orphan {
		r.t.Fatal("missing physical data or orphan coverage")
	}
	r.t.Logf("native_physical_reclamation tables=%d objects=%d parquet=%d bytes=%d remaining=0 unregistered_probe_reclaimed=true protected_prefixes=%d wait=%s unversioned_bucket=true", len(r.retired), objects, parquet, reclaimed, len(r.protected), time.Since(started).Round(time.Millisecond))
}
