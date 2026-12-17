package lakerecords

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestProjectionMetadataVersionedBucket(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	if endpoint == "" {
		t.Skip("isolated local MinIO required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "count-task-test", SecretAccessKey: "count-task-local-test"}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(endpoint); o.UsePathStyle = true })
	bucket := fmt.Sprintf("prepared-metadata-%d", time.Now().UnixNano())
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	artifact := strings.Replace(metadataTestArtifact, "s3://bucket/", "s3://"+bucket+"/", 1)
	location, err := projectionNativeLocation(artifact)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.TrimPrefix(location, "s3://"+bucket+"/") + "/metadata/v1.metadata.json"
	put := func(k string) {
		t.Helper()
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(k), Body: strings.NewReader("fixture")}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 129; i++ {
		put(key)
	}
	if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
		t.Fatal(err)
	}
	// Similar prefix and raw payload are outside the one authorized directory.
	sentinels := []string{strings.TrimPrefix(artifact, "s3://"+bucket+"/"), strings.Replace(key, "/metadata/", "-other/metadata/", 1), strings.TrimSuffix(key, "metadata/v1.metadata.json") + "data/shared.parquet"}
	for _, k := range sentinels {
		put(k)
	}
	clean, err := NewProjectionMetadataCleaner(client, bucket)
	if err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 2; turn++ {
		done, err := clean(ctx, artifact)
		if err != nil || done != (turn == 1) {
			t.Fatal("bounded cleanup", turn, done, err)
		}
	}
	if done, err := clean(ctx, artifact); err != nil || !done {
		t.Fatal("idempotent cleanup", done, err)
	}
	for _, k := range sentinels {
		if _, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(k)}); err != nil {
			t.Fatal("sentinel deleted", k, err)
		}
	}
	t.Log("129 versions plus delete marker retired in two pages; raw/near-prefix/data sentinels preserved", bucket)
}
