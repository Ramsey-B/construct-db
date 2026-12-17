package lakerecords

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

// This opt-in diagnostic uses a retained immutable posting snapshot. It proves
// the pinned DuckDB extension exposes the Iceberg partition and field bounds
// needed by the sorted-posting file selector; ordinary tests make no network
// calls.
func TestPostingMetadataBoundsIntegration(t *testing.T) {
	metadata := os.Getenv("LAKE_POSTING_METADATA")
	manifestList := os.Getenv("LAKE_POSTING_MANIFEST_LIST")
	if os.Getenv("LAKE_INTEGRATION") != "1" || metadata == "" || manifestList == "" {
		t.Skip("explicit retained posting metadata diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
		"SET autoinstall_known_extensions=false",
		"SET threads=1",
		"SET memory_limit='256MB'",
		"LOAD httpfs; LOAD iceberg",
		"SET http_retries=0",
		`CREATE SECRET fixture_s3 (TYPE S3, KEY_ID 'lake-local', SECRET 'lake-local-test-password', REGION 'us-east-1', ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false)`,
	} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	description, err := db.QueryContext(ctx, `DESCRIBE SELECT * FROM iceberg_metadata(`+literal(metadata)+`)`)
	if err != nil {
		t.Fatal(err)
	}
	for description.Next() {
		var name, kind, nullable string
		var key, defaultValue, extra sql.NullString
		if err = description.Scan(&name, &kind, &nullable, &key, &defaultValue, &extra); err != nil {
			description.Close()
			t.Fatal(err)
		}
		t.Logf("column=%s type=%s", name, kind)
	}
	if err = description.Close(); err != nil {
		t.Fatal(err)
	}
	var manifest string
	if err = db.QueryRowContext(ctx, `SELECT manifest_path FROM read_avro(`+literal(manifestList)+`) WHERE content=0 ORDER BY manifest_path LIMIT 1`).Scan(&manifest); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, `SELECT data_file.file_path,
to_json(data_file.partition)::VARCHAR,to_json(data_file.lower_bounds)::VARCHAR,
to_json(data_file.upper_bounds)::VARCHAR,data_file.content::VARCHAR,status::VARCHAR
FROM read_avro(`+literal(manifest)+`)
WHERE status IN (0,1) ORDER BY data_file.file_path LIMIT 8`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var path, partition, lower, upper, content, status string
		if err = rows.Scan(&path, &partition, &lower, &upper, &content, &status); err != nil {
			t.Fatal(err)
		}
		t.Logf("path=%s partition=%s lower=%s upper=%s content=%s status=%s", path, partition, lower, upper, content, status)
		seen++
	}
	if err = rows.Err(); err != nil || seen == 0 {
		t.Fatalf("posting metadata unavailable: rows=%d err=%v", seen, err)
	}
}
