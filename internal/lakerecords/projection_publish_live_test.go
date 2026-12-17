package lakerecords

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Unlike the retained server-policy probe, this tests the approved owned-files
// contract. No administrator-overwrite enforcement is asserted.
func TestProjectionConditionalPublicationMinIO(t *testing.T) {
	if os.Getenv("PROJECTION_PUBLICATION_MINIO_TEST") != "1" {
		t.Skip("explicit local MinIO publication qualification required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := s3.NewFromConfig(aws.Config{Region: "us-east-1", HTTPClient: &http.Client{Timeout: 15 * time.Second}, Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", "")}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://127.0.0.1:19000")
		o.UsePathStyle = true
	})
	bucket := fmt.Sprintf("projection-publication-%d", time.Now().UnixNano())
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatal(err)
	}
	prefix := bucket + "/"
	keys := []string{prefix + "race.parquet", prefix + "large.parquet", prefix + "typed.parquet", prefix + "scalar.parquet"}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for _, key := range keys {
			if _, err := client.DeleteObject(clean, &s3.DeleteObjectInput{Bucket: &bucket, Key: aws.String(key)}); err != nil {
				t.Error(err)
			}
		}
		if _, err := client.DeleteBucket(clean, &s3.DeleteBucketInput{Bucket: &bucket}); err != nil {
			t.Error(err)
		}
	})
	p := &projectionPublisher{client: client, bucket: bucket}
	location := "s3://" + bucket + "/" + keys[0]
	paths := []string{filepath.Join(t.TempDir(), "first"), filepath.Join(t.TempDir(), "second")}
	for i, path := range paths {
		if err := os.WriteFile(path, []byte(fmt.Sprintf("candidate-%d", i)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range paths {
		wg.Add(1)
		go func(i int) { defer wg.Done(); errs[i] = p.publish(ctx, location, paths[i]) }(i)
	}
	wg.Wait()
	winner := -1
	for i, err := range errs {
		if err == nil {
			if winner >= 0 {
				t.Fatal("both competing writers succeeded")
			}
			winner = i
		}
	}
	if winner < 0 {
		t.Fatal("no publication won", errs)
	}
	got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: aws.String(keys[0])})
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(got.Body)
	got.Body.Close()
	if err != nil || string(b) != fmt.Sprintf("candidate-%d", winner) {
		t.Fatal("winning bytes changed", err)
	}
	if err := p.publish(ctx, location, paths[winner]); err != nil {
		t.Fatal("identical retry", err)
	}

	large := filepath.Join(t.TempDir(), "large")
	f, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(projectionPartBytes + 17); err != nil {
		t.Fatal(err)
	}
	f.Close()
	// Multipart must not overwrite the race winner either.
	if err := p.publish(ctx, location, large); err == nil {
		t.Fatal("multipart replaced existing object")
	}
	if err := p.publish(ctx, "s3://"+bucket+"/"+keys[1], large); err != nil {
		t.Fatal("multipart create", err)
	}
	// This MinIO build lists old unrelated uploads even for a disposable bucket.
	// Scope the probe to its unique prefix; never abort someone else's upload.
	active, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: &bucket, Prefix: &prefix})
	if err != nil || len(active.Uploads) != 0 {
		t.Fatal("multipart attempts leaked", err)
	}

	db := stageTestDB(t)
	store, err := (&Store{}).WithProjectionObjectWriter(client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	for _, typed := range []bool{false, true} {
		layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
		write, key := writeScalarArtifact, keys[3]
		if typed {
			layout = []scalarProjection{subtreeLayout(t)}
			write, key = writeTypedArtifact, keys[2]
		}
		_, _, source := projectionExecutionFixture(t, db, layout, []string{`{"n":17,"a":[{"x":"yes"}]}`}, 1, fmt.Sprint(typed))
		rows, err := store.writeProjectionObject(ctx, "s3://"+bucket+"/"+key, func(local string) (int64, error) { return write(ctx, db, source, nil, local, layout) })
		if err != nil || rows != 1 {
			t.Fatal("validated Parquet publication", typed, rows, err)
		}
	}
	t.Log("competing create, identical retry, multipart conflict/abort/create, and scalar/typed validated Parquet publication pass")
}
