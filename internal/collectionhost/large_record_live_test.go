package collectionhost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestLargeRecordHostHTTP(t *testing.T) {
	if os.Getenv("LARGE_RECORD_HOST_TEST") != "1" {
		t.Skip("explicit local bucket fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	space := fmt.Sprintf("large_record_%d", time.Now().UnixNano())
	c := envConfig(t, map[string]string{
		"COLLECTION_API_TENANT": space, "LAKE_WAREHOUSE": space,
		"LAKE_CONTROL_DSN": os.Getenv("LAKE_TEST_CONTROL_DSN"),
		"LAKE_CATALOG_URL": "http://catalog:8181", "LAKE_BUCKET": "trino-application",
		"LAKE_S3_ENDPOINT": "http://objects:9000", "LAKE_S3_ACCESS_KEY": "count-task-test", "LAKE_S3_SECRET_KEY": "count-task-local-test",
		"LAKE_QUERY_S3_ACCESS_KEY": "constructdb-reader-test", "LAKE_QUERY_S3_SECRET_KEY": "constructdb-reader-local-test",
		"LAKE_EXTENSION_DIRECTORY":  "/opt/duckdb/extensions",
		"COLLECTION_QUERY_EXECUTOR": "duckdb", "COLLECTION_SUBTREE_PROJECTIONS": "1",
	})
	if err := c.InitLocal(ctx); err != nil {
		t.Fatal(err)
	}
	handler, ports, _, stopHost, err := c.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stopHost()
	workerCtx, stopWorker := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() {
		stopped <- ports.RunWorkers(workerCtx, jsonprofile.DefaultLimits(), 50*time.Millisecond, func(err error) {
			t.Log("worker retry", fieldValueErrorClass(err))
		})
	}()
	defer func() { stopWorker(); <-stopped }()
	server := httptest.NewServer(handler)
	defer server.Close()

	const collection = "/v2/collections/docs"
	const record = collection + "/records/id"
	request := func(method, path string, body io.Reader, operation string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", operation)
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	envelope := func(method, path string, body io.Reader, operation string, target any) int {
		t.Helper()
		resp := request(method, path, body, operation)
		defer resp.Body.Close()
		if resp.StatusCode < 300 && target != nil {
			if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(target); err != nil {
				t.Fatal(err)
			}
		}
		return resp.StatusCode
	}
	write := func(raw []byte) string {
		t.Helper()
		var issued struct {
			ID string `json:"operation_id"`
		}
		if code := envelope("POST", record+"/operations", nil, "", &issued); code != 201 || issued.ID == "" {
			t.Fatal("issue", code)
		}
		if code := envelope("PUT", record, bytes.NewReader(raw), issued.ID, nil); code != 202 {
			t.Fatal("write", code, len(raw))
		}
		return issued.ID
	}
	waitFor := func(check func() bool) {
		t.Helper()
		for !check() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	readOriginal := func(want []byte) {
		t.Helper()
		h := sha256.New()
		resp := request("GET", record, nil, "")
		defer resp.Body.Close()
		n, err := io.Copy(h, resp.Body)
		sum := sha256.Sum256(want)
		if err != nil || resp.StatusCode != 200 || n != int64(len(want)) || !bytes.Equal(h.Sum(nil), sum[:]) {
			t.Fatal("original bytes", n, resp.StatusCode, err)
		}
	}
	const prefix, suffix = ` {"payload":"`, `","n":17} `
	raw := bytes.Repeat([]byte("x"), jsonprofile.MaxRecordBytes)
	copy(raw, prefix)
	copy(raw[len(raw)-len(suffix):], suffix)
	op := write(raw)
	after, _ := json.Marshal(map[string]any{"after": []collectionapi.After{{RecordID: "id", OperationID: op}}})
	var schema collectionapi.Schema
	waitFor(func() bool {
		return envelope("POST", collection+"/schema", bytes.NewReader(after), "", &schema) == 200 &&
			schema.State == "ready" && schema.Complete && schema.RecordsSeen == 1
	})
	readOriginal(raw)
	var fields collectionapi.FieldPage
	body := fmt.Sprintf(`{"generation":%d,"limit":8}`, schema.Generation)
	if code := envelope("POST", collection+"/fields/search", strings.NewReader(body), "", &fields); code != 200 {
		t.Fatal("field search", code)
	}
	var id string
	for _, field := range fields.Fields {
		if field.Path == `$["n"]` {
			id = field.ID
		}
	}
	if id == "" {
		t.Fatal("schema missed the field after the large string")
	}
	queryInput := collectionapi.Query{Generation: schema.Generation,
		Plan:   queryspec.Plan{Collection: "docs", Output: "left", Mode: "sum", SumField: id},
		Limits: queryspec.Limits{Rows: 1, Bytes: 1024}}
	query, _ := json.Marshal(queryInput)
	var result collectionapi.Result
	if code := envelope("POST", collection+"/queries/execute", bytes.NewReader(query), "", &result); code != 200 ||
		!result.Complete || result.Count != 1 || result.Sum == nil || *result.Sum != "17" {
		_, err := ports.Execute(ctx, jsonprofile.Collection{TenantID: space, CollectionID: "docs"}, queryInput)
		t.Fatal("aggregate", code, result.Count, result.Sum, fieldValueErrorClass(err))
	}
	small := []byte(`{"n":19}`)
	op = write(small)
	waitFor(func() bool {
		var receipt collectionapi.Receipt
		return envelope("GET", record+"/operations/"+op, nil, "", &receipt) == 200 && receipt.Published
	})
	readOriginal(small)
	t.Logf("exact CRUD and schema/aggregate over %d raw bytes", len(raw))
}
