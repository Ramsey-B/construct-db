package lakemaintenance

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// Component transport gate: actual bulk registration, native Iceberg metadata
// and cold DuckDB reads of MinIO files. This is not the HTTP/concurrent growth
// gate. The old no-metrics descriptor is retained only as a comparison oracle;
// both tables reference the same immutable payload objects.
func TestPartitionedBulkMetricsMinIO(t *testing.T) {
	if os.Getenv("LAKE_BULK_METRICS_TEST") != "1" {
		t.Skip("explicit local bucket qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	c := Config{Catalog: "http://catalog:8181/catalog", Warehouse: "trino_application",
		Namespace: fmt.Sprintf("bulk_metrics_%d", time.Now().UnixNano()), S3Endpoint: "http://objects:9000",
		S3Region: "us-east-1", S3Key: "count-task-test", S3Secret: "count-task-local-test"}
	storage, err := storageProperties(c)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := rest.NewCatalog(ctx, "metrics-test", c.Catalog, rest.WithWarehouseLocation(c.Warehouse),
		rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}), rest.WithAdditionalProps(storage))
	if err != nil {
		t.Fatal(err)
	}
	if err = cat.CreateNamespace(ctx, table.Identifier{c.Namespace}, nil); err != nil {
		t.Fatal(err)
	}
	spec := bulkMetricsSpec()
	props := iceberg.Properties{"format-version": "2", "write.metadata.delete-after-commit.enabled": "false"}
	dir := t.TempDir()
	digest := strings.Repeat("a", 64)
	tenant := func(i int) string { return fmt.Sprintf("shared-tenant-prefix-longer-than-sixteen-%06d", i) }
	for _, count := range []int{32, 256} {
		name := fmt.Sprintf("bounded_%d", count)
		created, e := cat.CreateTable(ctx, table.Identifier{c.Namespace, name}, bulkMetricsSchema(), icebergcatalog.WithPartitionSpec(&spec), icebergcatalog.WithProperties(props))
		if e != nil {
			t.Fatal(e)
		}
		files := make([]BulkRegisterFile, count)
		for i := range files {
			files[i] = writeBulkMetricsFixture(t, filepath.Join(dir, fmt.Sprintf("%d-%d.parquet", count, i)), tenant(i), digest, true)
		}
		result, e := RegisterBulkFiles(ctx, c, BulkRegisterRequest{Table: name, Operation: "fixture", ExpectedUUID: created.Metadata().TableUUID().String(), Files: files})
		if e != nil || result.Files != count {
			t.Fatal(result, e)
		}
		bounded, e := cat.LoadTable(ctx, table.Identifier{c.Namespace, name})
		if e != nil {
			t.Fatal(e)
		}
		// Iceberg assigns field IDs on table creation. Always use that schema/spec,
		// never the fixture's original IDs, when constructing comparison entries.
		legacy, e := cat.CreateTable(ctx, table.Identifier{c.Namespace, fmt.Sprintf("unbounded_%d", count)}, bulkMetricsSchema(), icebergcatalog.WithPartitionSpec(&spec), icebergcatalog.WithProperties(props))
		if e != nil {
			t.Fatal(e)
		}
		legacy = table.New(legacy.Identifier(), legacy.Metadata(), legacy.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
			return icebergio.LoadFS(ctx, storage, legacy.MetadataLocation())
		}, cat)
		data := make([]iceberg.DataFile, count)
		legacySpec := legacy.Spec()
		for i, f := range files {
			b, e := iceberg.NewDataFileBuilder(legacySpec, iceberg.EntryContentData, result.Paths[i], iceberg.ParquetFile,
				map[int]any{legacySpec.Field(0).FieldID: *f.Partition}, nil, nil, f.Rows, f.Bytes)
			if e != nil {
				t.Fatal(e)
			}
			data[i] = b.Build()
		}
		tx := legacy.NewTransaction()
		if e = tx.AddDataFiles(ctx, data, nil, table.WithoutDuplicateCheck()); e != nil {
			t.Fatal(e)
		}
		legacy, e = tx.Commit(ctx)
		if e != nil {
			t.Fatal(e)
		}
		for _, arm := range []struct {
			name string
			tbl  *table.Table
		}{{"without_metrics", legacy}, {"footer_metrics", bounded}} {
			for _, probe := range []struct {
				name    string
				tenants []string
				want    int
			}{{"point", []string{tenant(3)}, 3}, {"two", []string{tenant(3), tenant(count - 2)}, 6}, {"absent", []string{tenant(count + 2)}, 0}} {
				db, e := sql.Open("duckdb", "")
				if e != nil {
					t.Fatal(e)
				}
				db.SetMaxOpenConns(1)
				literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
				for _, statement := range []string{
					"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
					"SET autoinstall_known_extensions=false; SET threads=1; SET memory_limit='256MB'; SET enable_external_file_cache=false; LOAD httpfs; LOAD iceberg; SET http_retries=0",
					"CREATE SECRET fixture (TYPE S3,KEY_ID 'count-task-test',SECRET 'count-task-local-test',REGION 'us-east-1',ENDPOINT 'objects:9000',URL_STYLE 'path',USE_SSL false)",
					"CALL enable_logging('HTTP')",
				} {
					if _, e = db.ExecContext(ctx, statement); e != nil {
						db.Close()
						t.Fatal(e)
					}
				}
				args := []any{arm.tbl.MetadataLocation(), arm.tbl.CurrentSnapshot().SnapshotID, digest}
				for _, value := range probe.tenants {
					args = append(args, value)
				}
				started := time.Now()
				rows, e := db.QueryContext(ctx, `SELECT tenant,record_id,revision FROM iceberg_scan(?,snapshot_from_id:=?) WHERE value_digest=? AND tenant IN (`+strings.TrimSuffix(strings.Repeat("?,", len(probe.tenants)), ",")+`)`, args...)
				if e != nil {
					db.Close()
					t.Fatal(e)
				}
				seen := map[string]bool{}
				for rows.Next() {
					var gotTenant, id string
					var revision sql.NullInt64
					if e = rows.Scan(&gotTenant, &id, &revision); e != nil {
						t.Fatal(e)
					}
					validTenant := false
					for _, value := range probe.tenants {
						validTenant = validTenant || value == gotTenant
					}
					wantRevision, validID := map[string]int64{"record-0": -9, "record-1": 200, "record-2": 0}[id]
					key := gotTenant + "/" + id
					if !validTenant || !validID || seen[key] || revision.Valid != (id != "record-2") || revision.Int64 != wantRevision {
						t.Fatal("wrong answer", gotTenant, id, revision)
					}
					seen[key] = true
				}
				if e = rows.Err(); e != nil {
					t.Fatal(e)
				}
				rows.Close()
				elapsed := time.Since(started)
				if len(seen) != probe.want {
					t.Fatal("wrong cardinality", len(seen), probe.want)
				}
				logs, e := db.QueryContext(ctx, `SELECT request.type::VARCHAR,request.url::VARCHAR,response.status::VARCHAR,to_json(response.headers)::VARCHAR FROM duckdb_logs_parsed('HTTP')`)
				if e != nil {
					t.Fatal(e)
				}
				gets, parquetGets, metadataGets, bytes := 0, 0, 0, int64(0)
				objects := map[string]bool{}
				for logs.Next() {
					var method, address, status, headers string
					if e = logs.Scan(&method, &address, &status, &headers); e != nil {
						t.Fatal(e)
					}
					if status != "OK_200" && status != "PartialContent_206" {
						t.Fatal("unsuccessful transport", status)
					}
					if method == "HEAD" {
						continue
					}
					if method != "GET" {
						t.Fatal("unexpected method", method)
					}
					var h map[string]string
					if json.Unmarshal([]byte(headers), &h) != nil {
						t.Fatal("invalid headers")
					}
					length := int64(-1)
					for k, v := range h {
						if strings.EqualFold(k, "Content-Length") {
							length, e = strconv.ParseInt(v, 10, 64)
							if e != nil {
								t.Fatal(e)
							}
						}
					}
					if length < 0 {
						t.Fatal("missing length")
					}
					u, e := url.Parse(address)
					if e != nil {
						t.Fatal(e)
					}
					gets++
					bytes += length
					if strings.HasSuffix(u.Path, ".parquet") {
						parquetGets++
						objects[u.Path] = true
					} else {
						metadataGets++
					}
				}
				if e = logs.Err(); e != nil {
					t.Fatal(e)
				}
				logs.Close()
				db.Close()
				t.Logf("bulk_metrics files=%d arm=%s probe=%s exact_rows=%d elapsed_ms=%d get=%d parquet_get=%d metadata_get=%d parquet_objects=%d response_bytes=%d", count, arm.name, probe.name, len(seen), elapsed.Milliseconds(), gets, parquetGets, metadataGets, len(objects), bytes)
				if arm.name == "footer_metrics" && len(objects) > len(probe.tenants)+1 {
					t.Fatal("unrelated payload fanout", len(objects))
				}
			}
		}
	}
}
