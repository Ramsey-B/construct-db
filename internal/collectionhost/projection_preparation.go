package collectionhost

import (
	"context"
	"errors"
	"io"

	"jsonstorage/internal/lakerecords"
)

// PrepareProjectionUnit opens a read-only object-storage session. Spark
// executors are given a bucket reader identity and never attach the catalog.
func PrepareProjectionUnit(ctx context.Context, get func(string) string, input io.Reader, output io.Writer) error {
	c := Config{
		Bucket: get("LAKE_BUCKET"), S3Endpoint: get("LAKE_S3_ENDPOINT"), Region: get("LAKE_S3_REGION"),
		S3Flavor: get("LAKE_S3_FLAVOR"), Extensions: get("LAKE_EXTENSION_DIRECTORY"),
		QueryAccessKey: get("LAKE_QUERY_S3_ACCESS_KEY"), QuerySecretKey: get("LAKE_QUERY_S3_SECRET_KEY"),
	}
	if c.Bucket == "" || c.S3Endpoint == "" || c.Extensions == "" || c.Region == "" ||
		(c.S3Flavor != "aws" && c.S3Flavor != "minio") ||
		(c.S3Flavor == "minio" && (c.QueryAccessKey == "" || c.QuerySecretKey == "")) {
		return errors.New("projection executor requires read-only bucket configuration")
	}
	return lakerecords.RunProjectionPreparationTask(ctx, c.queryOpener(), c.Bucket, input, output)
}
