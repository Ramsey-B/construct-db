package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

// Real immutable Avro/Parquet from the local bucket, not an enrolled collection
// or a claim that the total native inventory limit has been removed.
func TestSchemaMetadataPagesBucket(t *testing.T) {
	root := os.Getenv("LAKE_SCHEMA_PAGE_FIXTURE_ROOT")
	if os.Getenv("LAKE_INTEGRATION") != "1" || root == "" {
		t.Skip("explicit retained synthetic bucket metadata fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	literal := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	open := func() *sql.DB {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		for _, q := range []string{"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")), "SET autoinstall_known_extensions=false", "SET threads=2", "SET memory_limit='256MB'", "LOAD httpfs; LOAD iceberg", `CREATE SECRET fixture_s3 (TYPE S3, KEY_ID 'lake-local', SECRET 'lake-local-test-password', REGION 'us-east-1', ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false)`} {
			if _, err = db.ExecContext(ctx, q); err != nil {
				db.Close()
				t.Fatal(err)
			}
		}
		return db
	}
	db := open()
	defer func() { db.Close() }()
	snap := TableSnapshot{MetadataLocation: root + "metadata/fixture.json"}
	after := ""
	seen, pages, maxPage := 0, 0, 0
	for {
		p, err := readSchemaManifestPage(ctx, db, snap, root+"metadata/candidate.avro", after)
		if err != nil {
			t.Fatal(err)
		}
		if err = p.validate(snap, after, func(v schemaManifestEntry) string { return v.Path }); err != nil {
			t.Fatal(err)
		}
		for _, v := range p.Entries {
			want := fmt.Sprintf("%sdata/%05d-%s.parquet", root, seen, strings.Repeat("x", 480))
			if v.Path != want || v.Records != 1 || v.Status != 1 || v.Content != 0 {
				t.Fatal("manifest coverage differs", seen)
			}
			seen++
		}
		pages++
		maxPage = max(maxPage, len(p.Entries))
		after = p.Next
		if p.Done {
			break
		}
		if pages == 17 {
			db.Close()
			db = open()
		}
		if pages > 100 {
			t.Fatal("manifest failed to finish")
		}
	}
	if seen != 9001 {
		t.Fatal("incomplete retained manifest", seen)
	}
	t.Logf("real_avro entries=%d pages=%d max_page=%d reader_recreated=true", seen, pages, maxPage)
	// Unique synthetic file, no catalog update or overwrite of previous evidence.
	deleteFile := root + "data/schema-delete-pages-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ".parquet"
	q := `COPY (SELECT ` + literal(root+"data/") + ` || lpad(i::VARCHAR,5,'0') || '.parquet' AS file_path,0::BIGINT AS pos FROM range(4097) r(i)) TO ` + literal(deleteFile) + ` (FORMAT PARQUET)`
	if _, err := db.ExecContext(ctx, q); err != nil {
		t.Fatal(err)
	}
	after = ""
	seen, pages = 0, 0
	for {
		p, err := readSchemaDeletePage(ctx, db, snap, deleteFile, after)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range p.Entries {
			if v.Path != fmt.Sprintf("%sdata/%05d.parquet", root, seen) || v.Low != 0 || v.High != 0 || v.Rows != 1 || v.Nonnull != 1 {
				t.Fatal("delete target coverage differs", seen)
			}
			seen++
		}
		pages++
		after = p.Next
		if p.Done {
			break
		}
		if pages > 40 {
			t.Fatal("delete page failed to finish")
		}
	}
	if seen != 4097 {
		t.Fatal("delete targets truncated", seen)
	}
	t.Logf("real_parquet targets=%d pages=%d retained=%s", seen, pages, deleteFile)
}
