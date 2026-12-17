package collectionhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"jsonstorage/internal/execution/trino"
)

// Real negative permissions, not a flag claiming a client is read-only. Every
// mutation target belongs to this fixture. Production data/credentials untouched.
func TestPreparedReaderIsolation(t *testing.T) {
	if os.Getenv("PREPARED_HOST_TEST") != "1" {
		t.Skip("isolated local bucket/Trino stack required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c := envConfig(t, map[string]string{
		"LAKE_CONTROL_DSN": os.Getenv("LAKE_TEST_CONTROL_DSN"), "LAKE_CATALOG_URL": os.Getenv("TRINO_SUMMARY_TEST_CATALOG"),
		"LAKE_WAREHOUSE": "trino_application", "LAKE_BUCKET": "trino-application",
		"LAKE_S3_ENDPOINT": os.Getenv("TRINO_SUMMARY_TEST_OBJECTS"), "LAKE_S3_ACCESS_KEY": "count-task-test", "LAKE_S3_SECRET_KEY": "count-task-local-test",
		"LAKE_QUERY_S3_ACCESS_KEY": "constructdb-reader-test", "LAKE_QUERY_S3_SECRET_KEY": "constructdb-reader-local-test",
		"LAKE_EXTENSION_DIRECTORY": os.Getenv("LAKE_EXTENSION_DIRECTORY"),
	})
	writer := c.bucketClient(10 * time.Second)
	readConfig := c
	readConfig.AccessKey, readConfig.SecretKey = c.QueryAccessKey, c.QuerySecretKey
	reader := readConfig.bucketClient(10 * time.Second)
	key := fmt.Sprintf("reader-isolation/%d/sentinel", time.Now().UnixNano())
	if _, err := writer.PutObject(ctx, &s3.PutObjectInput{Bucket: &c.Bucket, Key: &key, Body: strings.NewReader("original")}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := writer.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: &c.Bucket, Key: &key}); err != nil {
			t.Error(err)
		}
	})
	denied := func(err error) {
		t.Helper()
		var e smithy.APIError
		if !errors.As(err, &e) || e.ErrorCode() != "AccessDenied" {
			t.Fatal("expected storage AccessDenied", err)
		}
	}
	_, err := reader.PutObject(ctx, &s3.PutObjectInput{Bucket: &c.Bucket, Key: &key, Body: strings.NewReader("overwrite")})
	denied(err)
	_, err = reader.PutObject(ctx, &s3.PutObjectInput{Bucket: &c.Bucket, Key: aws.String(key + "-new"), Body: strings.NewReader("new")})
	denied(err)
	_, err = reader.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &c.Bucket, Key: &key})
	denied(err)
	_, err = reader.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &c.Bucket, Key: aws.String(key + "-multipart")})
	denied(err)
	object, err := reader.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.Bucket, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(object.Body)
	object.Body.Close()
	if err != nil || string(data) != "original" {
		t.Fatal("sentinel changed", string(data), err)
	}
	db, err := c.queryOpener()(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var raw string
	if err = db.QueryRowContext(ctx, "SELECT decode(content) FROM read_blob(?)", "s3://"+c.Bucket+"/"+key).Scan(&raw); err != nil || raw != "original" {
		t.Fatal("reader engine cannot read", raw, err)
	}
	var attached int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_databases() WHERE database_name='lake'").Scan(&attached); err != nil || attached != 0 {
		t.Fatal("mutable catalog attached", attached, err)
	}
	_, err = db.ExecContext(ctx, "COPY (SELECT 1 n) TO "+literal("s3://"+c.Bucket+"/"+key+"-duck.parquet")+" (FORMAT PARQUET)")
	if err == nil || (!strings.Contains(err.Error(), "403") && !strings.Contains(err.Error(), "AccessDenied")) {
		t.Fatal("DuckDB write not denied by storage", err)
	}
	remote, err := trino.New(os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"))
	if err != nil {
		t.Fatal(err)
	}
	query, err := remote.WithUser("constructdb_reader")
	if err != nil {
		t.Fatal(err)
	}
	table := fmt.Sprintf("reader_isolation_%d", time.Now().UnixNano())
	qualified := "lake.generic." + table
	if _, err = remote.Query(ctx, "CREATE TABLE "+qualified+" (n BIGINT)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if _, err := remote.Query(cleanup, "DROP TABLE "+qualified); err != nil {
			t.Error(err)
		}
	})
	if _, err = remote.Query(ctx, "INSERT INTO "+qualified+" VALUES 7"); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"INSERT INTO " + qualified + " VALUES 9",
		"DELETE FROM " + qualified,
		"UPDATE " + qualified + " SET n=10",
		"DROP TABLE " + qualified,
		"CREATE TABLE " + qualified + "_other (n BIGINT)",
		"CALL lake.system.unregister_table(schema_name => 'generic', table_name => '" + table + "')",
		"SELECT * FROM control.information_schema.tables LIMIT 1",
	} {
		if _, err = query.Query(ctx, statement); err == nil || !strings.Contains(err.Error(), "PERMISSION_DENIED (4)") {
			t.Fatal("Trino mutation/control access not denied", statement, err)
		}
	}
	result, err := query.Query(ctx, "SELECT n,current_user FROM "+qualified)
	if err != nil || len(result.Rows) != 1 || string(result.Rows[0][0]) != "7" || string(result.Rows[0][1]) != `"constructdb_reader"` {
		t.Fatal("native reader result", result, err)
	}
	t.Log("reader S3 create/overwrite/delete/multipart denied; DuckDB reads with no mutable catalog and bucket COPY denied; Trino reads exact native row while DML/DDL/procedure/control access denied")
}
