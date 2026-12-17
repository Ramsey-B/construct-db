package lakecontract

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/lakerecords"
)

// Use the same conditional publisher as the application, including metered
// endpoints where a test accounts for preparation requests.
func projectionPublisherFixture(t *testing.T, store *lakerecords.Store, endpoint string) *lakerecords.Store {
	t.Helper()
	var provider aws.CredentialsProvider = credentials.NewStaticCredentialsProvider(lakeTestAccessKey(), lakeTestSecretKey(), "")
	if lakeTestS3Flavor() == "aws" {
		provider = aws.NewCredentialsCache(ec2rolecreds.New())
	}
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}
	client := s3.NewFromConfig(aws.Config{Region: lakeTestRegion(), Credentials: provider}, func(o *s3.Options) {
		o.BaseEndpoint = &endpoint
		o.UsePathStyle = lakeTestS3Flavor() != "aws"
	})
	next, err := store.WithProjectionObjectWriter(client, lakeTestValue("LAKE_TEST_BUCKET", "lake-preflight"))
	if err != nil {
		t.Fatal(err)
	}
	return next
}
