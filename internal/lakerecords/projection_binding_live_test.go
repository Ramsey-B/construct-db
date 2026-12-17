package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// Finite compatibility gate for the existing local bucket implementation. Use a
// disposable bucket, never the application bucket/policy or environment secrets.
// This tests server enforcement, not a successful conditional PUT in isolation:
// every writer must be prevented from replacing bytes after validation.
func TestProjectionImmutableBindingMinIO(t *testing.T) {
	if os.Getenv("PROJECTION_BINDING_MINIO_TEST") != "1" {
		t.Skip("explicit local MinIO binding qualification required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := s3.NewFromConfig(aws.Config{
		Region: "us-east-1", HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", ""),
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://127.0.0.1:19000")
		o.UsePathStyle = true
	})
	bucket := fmt.Sprintf("projection-binding-%d", time.Now().UnixNano())
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatal(err)
	}
	key := "prepared/validated.parquet"
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		// Exact test-owned objects only; a failed probe must not leave policies
		// or fixtures behind, or alter any pre-existing bucket's controls.
		_, _ = client.DeleteBucketPolicy(clean, &s3.DeleteBucketPolicyInput{Bucket: &bucket})
		if _, err := client.DeleteObject(clean, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}); err != nil {
			t.Error("test object cleanup", err)
		}
		if _, err := client.DeleteBucket(clean, &s3.DeleteBucketInput{Bucket: &bucket}); err != nil {
			t.Error("test bucket cleanup", err)
		}
	})
	code := func(err error) string {
		var api smithy.APIError
		if errors.As(err, &api) {
			return api.ErrorCode()
		}
		if err != nil {
			return "transport_error"
		}
		return "success"
	}
	put := func(body string, conditional bool) (*s3.PutObjectOutput, error) {
		in := &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: strings.NewReader(body)}
		if conditional {
			in.IfNoneMatch = aws.String("*")
		}
		return client.PutObject(ctx, in)
	}
	first, err := put("validated object bytes", true)
	if err != nil || aws.ToString(first.ETag) == "" {
		t.Fatal("initial conditional creation", err)
	}
	_, err = put("replacement object bytes", true)
	if code(err) != "PreconditionFailed" {
		t.Fatal("conditional overwrite not rejected", err)
	}
	// A plain PUT demonstrates the actual gap without touching application data.
	if _, err = put("replacement object bytes", false); err != nil {
		t.Fatal("unrestricted control write", err)
	}
	read, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(read.Body)
	err = errors.Join(err, read.Body.Close())
	if err != nil || string(got) != "replacement object bytes" {
		t.Fatal("unversioned replacement control", err)
	}
	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key, IfMatch: first.ETag})
	if code(err) != "PreconditionFailed" {
		t.Fatal("old receipt unexpectedly reads replaced bytes", err)
	}
	policy, _ := json.Marshal(map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Sid": "RequireConditionalPreparedPut", "Effect": "Deny", "Principal": "*",
			"Action": "s3:PutObject", "Resource": "arn:aws:s3:::" + bucket + "/prepared/*",
			"Condition": map[string]any{"Null": map[string]string{"s3:if-none-match": "true"}},
		}},
	})
	_, err = client.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: &bucket, Policy: aws.String(string(policy))})
	if err != nil {
		// Preserve the service's specific refusal: no cached successful HEAD,
		// upload receipt or write-once flag can replace missing enforcement.
		t.Logf("binding_qualification conditional_create=PASS conditional_overwrite=REJECTED unrestricted_overwrite=ALLOWED old_etag_read=REJECTED policy=%s", code(err))
		t.Fatalf("immutable publication/read binding unavailable: %v", err)
	}
	_, err = put("must not replace validated bytes", false)
	if code(err) != "AccessDenied" {
		t.Fatal("policy accepted but unconditional replacement still possible", err)
	}
	t.Log("binding_qualification conditional_create=PASS conditional_overwrite=REJECTED unrestricted_overwrite=DENIED enforced_write_once=PASS")
}
