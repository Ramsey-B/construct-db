package lakecontract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func lakeTestValue(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func lakeTestCatalogOrigin() string {
	return strings.TrimRight(lakeTestValue("LAKE_TEST_CATALOG_ORIGIN", "http://catalog:8181"), "/")
}

func lakeTestCatalogEndpoint() string { return lakeTestCatalogOrigin() + "/catalog" }

func lakeTestBucketOrigin() string {
	return strings.TrimRight(lakeTestValue("LAKE_TEST_BUCKET_ORIGIN", "http://minio:9000"), "/")
}

func lakeTestStorageProfileEndpoint() string {
	return strings.TrimRight(lakeTestValue("LAKE_TEST_STORAGE_PROFILE_ENDPOINT", lakeTestBucketOrigin()), "/")
}

func lakeTestRegion() string    { return lakeTestValue("LAKE_TEST_S3_REGION", "us-east-1") }
func lakeTestAccessKey() string { return lakeTestValue("LAKE_TEST_S3_ACCESS_KEY", "lake-local") }
func lakeTestSecretKey() string {
	return lakeTestValue("LAKE_TEST_S3_SECRET_KEY", "lake-local-test-password")
}

func lakeTestS3Flavor() string { return lakeTestValue("LAKE_TEST_S3_FLAVOR", "minio") }

func lakeDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	dir := os.Getenv("LAKE_EXTENSION_DIRECTORY")
	if dir == "" {
		t.Fatal("LAKE_EXTENSION_DIRECTORY is required")
	}
	lakeExec(t, db, "SET extension_directory = '"+strings.ReplaceAll(dir, "'", "''")+"'")
	lakeExec(t, db, "SET autoinstall_known_extensions = false")
	lakeExec(t, db, "SET threads = 2")
	lakeExec(t, db, "SET memory_limit = '1GB'")
	return db
}

func lakeExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestInstallLakeExtensions(t *testing.T) {
	if os.Getenv("LAKE_INSTALL_EXTENSIONS") != "1" {
		t.Skip("explicit build-time extension install only")
	}
	db := lakeDB(t)
	for _, name := range []string{"httpfs", "avro", "iceberg", "aws"} {
		lakeExec(t, db, "INSTALL "+name+" FROM core")
		lakeExec(t, db, "LOAD "+name)
	}
	logLakeArtifacts(t, db)
}

func logLakeArtifacts(t *testing.T, db *sql.DB) {
	t.Helper()
	var version string
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != "v1.5.5" {
		t.Fatalf("unexpected DuckDB %s", version)
	}
	t.Logf("DuckDB %s", version)
	for _, name := range []string{"httpfs", "avro", "iceberg", "aws"} {
		var version, path string
		if err := db.QueryRow("SELECT extension_version, install_path FROM duckdb_extensions() WHERE extension_name = ?", name).Scan(&version, &path); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(data)
		got := hex.EncodeToString(digest[:])
		// Signed core artifacts captured on linux_arm64, DuckDB 1.5.5.
		// A changed upstream artifact fails closed instead of silently changing a trial.
		want := map[string]string{
			"httpfs":  "eba6e263e395a83966090f1f11ade63630b1b21422f0f2813858d179d42ea1e9",
			"avro":    "3b914e31ca60e6866090a14a9fd8198574eef4898a3840547e2d2b660f7666fe",
			"iceberg": "84e53979bccccf99cb0ffb389a5d4396092660750e571d34dea8ed38ba58dc60",
			"aws":     "4c891b0833524e00db01269033dfafcbe6acea8c8fed7afd23874664ee7d1545",
		}[name]
		if filepath.Base(filepath.Dir(path)) != "linux_arm64" || got != want {
			t.Fatalf("unqualified artifact %s (%s): sha256=%s", name, path, got)
		}
		t.Logf("extension=%s version=%s sha256=%s", name, version, got)
	}
}

func management(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, lakeTestCatalogOrigin()+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func bootstrapLake(t *testing.T) string {
	t.Helper()
	code, body := management(t, "POST", "/management/v1/bootstrap", map[string]any{"accept-terms-of-use": true})
	if code != 204 && code != 200 && code != 400 && code != 409 {
		t.Fatalf("bootstrap %d: %s", code, body)
	}
	// Unique warehouse keeps each attempt's evidence and avoids destructive resets.
	name := fmt.Sprintf("preflight_%d", time.Now().UnixNano())
	bucket := os.Getenv("LAKE_TEST_BUCKET")
	if bucket == "" {
		bucket = "lake-preflight"
	}
	profile := map[string]any{"type": "s3", "bucket": bucket, "key-prefix": name, "endpoint": lakeTestStorageProfileEndpoint(), "region": lakeTestRegion(), "path-style-access": true, "flavor": "minio", "sts-enabled": false}
	credential := map[string]any{"type": "s3", "credential-type": "access-key", "aws-access-key-id": lakeTestAccessKey(), "aws-secret-access-key": lakeTestSecretKey()}
	if lakeTestS3Flavor() == "aws" {
		profile["path-style-access"] = false
		profile["flavor"] = "aws"
		credential = map[string]any{"type": "s3", "credential-type": "aws-system-identity"}
	}
	code, body = management(t, "POST", "/management/v1/warehouse", map[string]any{
		"warehouse-name": name, "project-id": "00000000-0000-0000-0000-000000000000",
		"storage-profile":    profile,
		"storage-credential": credential,
	})
	if code != 201 {
		t.Fatalf("create warehouse %d: %s", code, body)
	}
	var result struct {
		ID string `json:"warehouse-id"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatal(err)
	}
	if result.ID == "" {
		t.Fatal("warehouse ID missing")
	}
	t.Logf("retained warehouse=%s id=%s", name, result.ID)
	return name
}

func attachLake(t *testing.T, db *sql.DB, warehouse string) {
	attachLakeAt(t, db, warehouse, "http://catalog:8181/catalog")
}

func attachLakeAt(t *testing.T, db *sql.DB, warehouse, endpoint string) {
	t.Helper()
	lakeExec(t, db, "LOAD httpfs; LOAD iceberg")
	lakeExec(t, db, `CREATE SECRET fixture_s3 (TYPE S3, KEY_ID 'lake-local', SECRET 'lake-local-test-password', REGION 'us-east-1', ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false)`)
	// Unknown commit outcome is not permission to remove possibly committed files.
	lakeExec(t, db, "ATTACH '"+warehouse+"' AS lake (TYPE iceberg, ENDPOINT '"+endpoint+"', AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)")
}

func TestLakeCatalogLifecycle(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose integration only")
	}
	warehouse := bootstrapLake(t)
	writer := lakeDB(t)
	attachLake(t, writer, warehouse)
	logLakeArtifacts(t, writer)
	lakeExec(t, writer, "CREATE SCHEMA lake.fixture")
	lakeExec(t, writer, `CREATE TABLE lake.fixture.records (
		tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR, revision BIGINT,
		raw_bytes BLOB, mutation_id VARCHAR,
		p_items STRUCT(name VARCHAR, version VARCHAR)[]
	) WITH ('format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='false')`)
	raw := []byte(" {\n\"n\":9007199254740993,\"name\":\"\\u00e9\",\"items\":[{\"name\":\"editor\",\"version\":\"1\"}]}\n")
	lakeExec(t, writer, `INSERT INTO lake.fixture.records VALUES ('t1','assets','r1',1,?,'m1',[{'name':'editor','version':'1'}])`, raw)
	assertLakeRecord(t, warehouse, raw, 1)
	initial := lakeMetadata(t, warehouse)
	var file string
	if err := writer.QueryRow("SELECT file_path FROM iceberg_metadata(?) WHERE content='EXISTING' AND status!='DELETED' LIMIT 1", initial.Location).Scan(&file); err != nil {
		t.Fatal(err)
	}
	var binaryFields, otherCompression int
	if err := writer.QueryRow("SELECT count(*) FROM parquet_schema(?) WHERE name='raw_bytes' AND type='BYTE_ARRAY' AND converted_type IS NULL AND field_id > 0", file).Scan(&binaryFields); err != nil {
		t.Fatal(err)
	}
	if err := writer.QueryRow("SELECT count(*) FROM parquet_metadata(?) WHERE compression != 'ZSTD'", file).Scan(&otherCompression); err != nil {
		t.Fatal(err)
	}
	if binaryFields != 1 || otherCompression != 0 {
		t.Fatalf("nonportable raw/compression: binaryFields=%d nonZstd=%d", binaryFields, otherCompression)
	}
	replacement := []byte(`{"items":[{"name":"editor","version":"2"}],"changed":true}`)
	lakeExec(t, writer, `UPDATE lake.fixture.records SET revision=2,raw_bytes=?,mutation_id='m2',p_items=[{'name':'editor','version':'2'}] WHERE tenant_id='t1' AND record_id='r1'`, replacement)
	assertLakeRecord(t, warehouse, replacement, 2)
	updated := lakeMetadata(t, warehouse)
	var deletes int
	if err := writer.QueryRow("SELECT count(*) FROM iceberg_metadata(?) WHERE content = 'POSITION_DELETES' AND status != 'DELETED'", updated.Location).Scan(&deletes); err != nil {
		t.Fatal(err)
	}
	if deletes < 1 {
		t.Fatal("replacement produced no live v2 positional delete file")
	}
	t.Logf("v2 positional delete entries after replacement: %d", deletes)
	var pinnedRaw []byte
	if err := writer.QueryRow("SELECT raw_bytes FROM iceberg_scan(?, snapshot_from_id := ?) WHERE record_id='r1'", updated.Location, initial.Metadata.Snapshot).Scan(&pinnedRaw); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pinnedRaw, raw) {
		t.Fatal("pinned old snapshot changed after replacement")
	}
	lakeExec(t, writer, "DELETE FROM lake.fixture.records WHERE tenant_id='t1' AND record_id='r1'")
	reader := lakeDB(t)
	attachLake(t, reader, warehouse)
	var count int
	if err := reader.QueryRow("SELECT count(*) FROM lake.fixture.records").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("deleted row still visible: %d", count)
	}
	lakeExec(t, writer, `INSERT INTO lake.fixture.records VALUES ('t1','assets','r1',3,?,'m3',[{'name':'editor','version':'1'}])`, raw)
	assertLakeRecord(t, warehouse, raw, 3)
	lakeExec(t, writer, `MERGE INTO lake.fixture.records AS target
		USING (SELECT 't1' AS tenant_id, 'assets' AS collection_id, 'r1' AS record_id, CAST(? AS BLOB) AS raw_bytes) AS source
		ON target.tenant_id=source.tenant_id AND target.collection_id=source.collection_id AND target.record_id=source.record_id
		WHEN MATCHED THEN UPDATE SET raw_bytes=source.raw_bytes`, raw)
	assertLakeRecord(t, warehouse, raw, 3)
	lakeExec(t, writer, `INSERT INTO lake.fixture.records VALUES
		('t1','assets','trap',1,CAST('{"items":[{"name":"editor","version":"1"},{"name":"other","version":"2"}]}' AS BLOB),'trap',
		[{'name':'editor','version':'1'},{'name':'other','version':'2'}]),
		('t1','assets','match',1,CAST('{"items":[{"name":"editor","version":"2"},{"name":"editor","version":"2"}]}' AS BLOB),'match',
		[{'name':'editor','version':'2'},{'name':'editor','version':'2'}])`)
	if err := writer.QueryRow(`SELECT count(*) FROM lake.fixture.records AS r WHERE tenant_id='t1' AND EXISTS
		(SELECT 1 FROM UNNEST(r.p_items) AS a(item) WHERE item.name='editor' AND item.version='2')`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("Iceberg array correlation/parent count: got %d want 1", count)
	}
	t.Log("PASS insert/full replacement/delete/recreate with fresh independent readers and exact raw bytes")
	if !t.Run("conflicting_writers", func(t *testing.T) {
		a, b := lakeDB(t), lakeDB(t)
		attachLake(t, a, warehouse)
		attachLake(t, b, warehouse)
		lakeExec(t, a, "BEGIN")
		lakeExec(t, b, "BEGIN")
		lakeExec(t, a, "UPDATE lake.fixture.records SET revision=4,mutation_id='m4' WHERE record_id='r1'")
		lakeExec(t, b, "UPDATE lake.fixture.records SET revision=5,mutation_id='stale' WHERE record_id='r1'")
		assertLakeRecord(t, warehouse, raw, 3) // readers continue while writes are staged
		lakeExec(t, a, "COMMIT")
		_, err := b.Exec("COMMIT")
		if err == nil {
			t.Fatal("conflicting writer silently committed against a stale base")
		}
		t.Logf("stale commit rejected: %v", err)
		assertLakeRecord(t, warehouse, raw, 4)
	}) {
		return
	}
	if !t.Run("lost_commit_response", func(t *testing.T) {
		lostResponse(t, warehouse)
	}) {
		return
	}
	t.Logf("restart verification: LAKE_VERIFY_WAREHOUSE=%s", warehouse)
}

type lakeTableMetadata struct {
	Location string `json:"metadata-location"`
	Metadata struct {
		Format   int   `json:"format-version"`
		Snapshot int64 `json:"current-snapshot-id"`
	} `json:"metadata"`
}

func lakeMetadata(t *testing.T, warehouse string) lakeTableMetadata {
	t.Helper()
	code, body := management(t, "GET", "/catalog/v1/config?warehouse="+url.QueryEscape(warehouse), nil)
	if code != 200 {
		t.Fatalf("catalog config: %d", code)
	}
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err := json.Unmarshal(body, &cfg); err != nil {
		t.Fatal(err)
	}
	code, body = management(t, "GET", "/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/fixture/tables/records", nil)
	if code != 200 {
		t.Fatalf("table metadata: %d", code)
	}
	var m lakeTableMetadata
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	if m.Metadata.Format != 2 || m.Location == "" || m.Metadata.Snapshot == 0 {
		t.Fatalf("unexpected metadata: %+v", m)
	}
	return m
}

var responseLossRaw = []byte(`{"stage":"response-loss","revision":6}`)

func lostResponse(t *testing.T, warehouse string) {
	t.Helper()
	target, _ := url.Parse("http://catalog:8181")
	proxy := httputil.NewSingleHostReverseProxy(target)
	var dropped, forwarded atomic.Int32
	var endpoint string
	proxy.ModifyResponse = func(resp *http.Response) error {
		if strings.HasSuffix(resp.Request.URL.Path, "/config") && resp.StatusCode == 200 {
			var cfg map[string]any
			if err := json.NewDecoder(resp.Body).Decode(&cfg); err != nil {
				return err
			}
			resp.Body.Close()
			// Keep catalog traffic on the fault injector; never change S3 paths.
			overrides, ok := cfg["overrides"].(map[string]any)
			if !ok {
				return fmt.Errorf("catalog config missing overrides")
			}
			overrides["uri"] = endpoint + "/catalog"
			body, err := json.Marshal(cfg)
			if err != nil {
				return err
			}
			resp.Body = io.NopCloser(bytes.NewReader(body))
			resp.ContentLength = int64(len(body))
			resp.Header.Set("Content-Length", fmt.Sprint(len(body)))
		}
		if resp.Request.Method == "POST" && (strings.HasSuffix(resp.Request.URL.Path, "/tables/records") || strings.HasSuffix(resp.Request.URL.Path, "/transactions/commit")) {
			forwarded.Add(1)
			if resp.StatusCode == 200 || resp.StatusCode == 204 {
				dropped.Add(1)
				resp.Body.Close()
				return fmt.Errorf("injected response loss after successful catalog commit")
			}
		}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		// Close the connection without sending the successful response to DuckDB.
		if h, ok := w.(http.Hijacker); ok {
			conn, _, hijackErr := h.Hijack()
			if hijackErr == nil {
				conn.Close()
				return
			}
		}
		http.Error(w, "injected response loss", http.StatusBadGateway)
	}
	server := httptest.NewUnstartedServer(proxy)
	endpoint = "http://" + server.Listener.Addr().String()
	server.Start()
	defer server.Close()
	db := lakeDB(t)
	attachLakeAt(t, db, warehouse, endpoint+"/catalog")
	lakeExec(t, db, "SET http_retries = 0")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, "UPDATE lake.fixture.records SET revision=6,raw_bytes=?,mutation_id='m6' WHERE record_id='r1'", responseLossRaw)
	if dropped.Load() != 1 || forwarded.Load() != 1 {
		t.Fatalf("fault not bounded to one committed request: dropped=%d forwarded=%d err=%v", dropped.Load(), forwarded.Load(), err)
	}
	if err == nil {
		t.Fatal("expected unknown-outcome error after dropped response")
	}
	t.Logf("caller received unknown commit outcome: %v", err)
	// No blind mutation replay. Reconcile via an independent catalog reader.
	assertLakeRecord(t, warehouse, responseLossRaw, 6)
	t.Log("committed raw files remain readable after lost response; reconciliation finds exactly one revision 6")
}

func TestLakeReadRetained(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_VERIFY_WAREHOUSE") == "" {
		t.Skip("explicit retained warehouse after catalog restart only")
	}
	assertLakeRecord(t, os.Getenv("LAKE_VERIFY_WAREHOUSE"), responseLossRaw, 6)
}

func assertLakeRecord(t *testing.T, warehouse string, want []byte, revision int64) {
	t.Helper()
	db := lakeDB(t)
	attachLake(t, db, warehouse)
	rows, err := db.Query("SELECT raw_bytes,revision FROM lake.fixture.records WHERE tenant_id='t1' AND record_id='r1'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		var raw []byte
		var got int64
		if err := rows.Scan(&raw, &got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, want) || got != revision {
			t.Fatalf("raw/revision mismatch: revision=%d want=%d", got, revision)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected one current row, got %d", count)
	}
}
