package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// Use the existing native bounded registrar, not Trino add_files: the latter
// enumerates every previously registered file on each append. This fixture owns
// its tables/receipts explicitly; durable root publication remains a separate gate.
func projectionInteropRegistrar(t *testing.T, ctx context.Context, schema string) func(string, []string, []int64) {
	t.Helper()
	return projectionInteropRegistrarInWarehouse(t, ctx, schema, "trino-summary")
}

func projectionInteropRegistrarInWarehouse(t *testing.T, ctx context.Context, schema, warehouse string) func(string, []string, []int64) {
	t.Helper()
	catalog, objects := os.Getenv("TRINO_SUMMARY_TEST_CATALOG"), os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, catalog+"/catalog/v1/config?warehouse="+url.QueryEscape(warehouse), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	var config struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err != nil || resp.StatusCode != 200 || json.Unmarshal(body, &config) != nil || config.Defaults["prefix"] == "" {
		t.Fatal("catalog configuration unavailable", err, resp.StatusCode)
	}
	load, err := RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, catalog+"/catalog/v1/"+url.PathEscape(config.Defaults["prefix"])+"/namespaces/"+schema+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	client := s3.NewFromConfig(aws.Config{Region: "us-east-1", Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: "count-task-test", SecretAccessKey: "count-task-local-test"}, nil
	})}, func(o *s3.Options) { o.BaseEndpoint = aws.String(objects); o.UsePathStyle = true })
	binary := os.Getenv("LAKE_TEST_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/lake-compact"
	}
	register, err := NewBulkExistingPageCommand(MaintenanceCommandConfig{Binary: binary, Catalog: catalog + "/catalog", Warehouse: warehouse, Namespace: schema,
		Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT="+objects, "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=count-task-test", "LAKE_MAINTENANCE_S3_SECRET=count-task-local-test")})
	if err != nil {
		t.Fatal(err)
	}
	type savedPage struct {
		table, operation, idempotencyKey string
		before                           TableSnapshot
		files                            []BulkRegistrationFile
	}
	var previous *savedPage
	n := 0
	return func(table string, paths []string, rows []int64) {
		t.Helper()
		before, err := load(ctx, table)
		if err != nil || len(paths) != len(rows) {
			t.Fatal("prepared table identity", before, err)
		}
		files := make([]BulkRegistrationFile, len(paths))
		for i, path := range paths {
			u, err := url.Parse(path)
			if err != nil {
				t.Fatal(err)
			}
			h, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
			if err != nil {
				t.Fatal(err)
			}
			f := BulkRegistrationFile{Source: path, Rows: rows[i], Bytes: aws.ToInt64(h.ContentLength), ETag: aws.ToString(h.ETag), VersionID: aws.ToString(h.VersionId)}
			// Existing-page Digest binds the accepted receipt, not a claim to have
			// rescanned and SHA-hashed the payload. Native HEAD/footer checks bind it.
			wire, _ := json.Marshal(f)
			f.Digest = hashString(string(wire))
			files[i] = f
		}
		n++
		op := fmt.Sprintf("prepared_page_%d", n)
		// Catalog idempotency is warehouse-scoped, not table-scoped. A fixed
		// test UUID can replay an unrelated earlier fixture's commit response.
		// Production likewise allocates once per page and reuses only on retry.
		key := uuid.Must(uuid.NewV7()).String()
		if err = register(ctx, table, before, op, key, files); err != nil {
			t.Fatal("zero-copy prepared registration", err)
		}
		after, err := load(ctx, table)
		if err != nil || after.TableUUID != before.TableUUID || after.SnapshotID == before.SnapshotID {
			t.Fatal("prepared page did not advance exactly the bound table", before, after, err)
		}
		// Simulate loss of the successful reply: replay the SAME predecessor and
		// receipt. It must acknowledge, without appending duplicate rows/files.
		if err = register(ctx, table, before, op, key, files); err != nil {
			t.Fatal("page reply-loss recovery", err)
		}
		replayed, err := load(ctx, table)
		if err != nil || replayed.SnapshotID != after.SnapshotID {
			t.Fatal("replay created another snapshot", replayed, err)
		}
		changed := append([]BulkRegistrationFile(nil), files...)
		changed[0].ETag = `"wrong-object-identity"`
		if register(ctx, table, before, op, key, changed) == nil {
			t.Fatal("changed receipt accepted on replay")
		}
		if register(ctx, table, after, op+"_bad_object", uuid.Must(uuid.NewV7()).String(), changed) == nil {
			t.Fatal("changed object identity accepted on a new page")
		}
		wrong := before
		wrong.TableUUID = "00000000-0000-0000-0000-000000000000"
		if register(ctx, table, wrong, op, key, files) == nil {
			t.Fatal("wrong prepared table UUID accepted")
		}
		if previous != nil && previous.table == table {
			if register(ctx, table, previous.before, previous.operation, previous.idempotencyKey, previous.files) == nil {
				t.Fatal("old page replay accepted after next page advanced")
			}
		}
		previous = &savedPage{table: table, operation: op, idempotencyKey: key, before: before, files: files}
		unchanged, err := load(ctx, table)
		if err != nil || unchanged.SnapshotID != after.SnapshotID {
			t.Fatal("rejected registration changed the table", unchanged, err)
		}
		if table == "receipt_probe" {
			// Deliberately damage ONLY this disposable probe's object, after its
			// commit. The unchanged saved request must not replay successfully.
			u, _ := url.Parse(paths[0])
			_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/")), Body: bytes.NewReader([]byte("deliberate receipt corruption"))})
			if err != nil {
				t.Fatal(err)
			}
			if register(ctx, table, before, op, key, files) == nil {
				t.Fatal("committed page replay accepted an overwritten bucket object")
			}
			t.Log("overwritten bucket object rejected during committed-page replay")
		}
		t.Logf("native exact page table=%s files=%d replay_same_snapshot=true changed_receipt_uuid_predecessor_rejected=true", table, len(files))
	}
}
