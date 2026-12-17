package lakerecords

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// Finite physical-access experiment. No publication capabilities or full-query
// claims: compare sparse, widely separated IDs over identical sorted values.
func TestSparseLayoutExperiment(t *testing.T) {
	if os.Getenv("QUERY_SPARSE_LAYOUT_TEST") != "1" {
		t.Skip("explicit physical layout experiment")
	}
	writer := stageTestDB(t)
	configure := func(db *sql.DB) {
		if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
			if _, err := db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
				t.Fatal(err)
			}
		}
	}
	configure(writer)
	if _, err := writer.Exec("SET memory_limit='512MiB'; SET threads=3; LOAD httpfs"); err != nil {
		t.Fatal(err)
	}
	var transferred atomic.Int64
	var current atomic.Value
	current.Store("")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, err := os.Open(current.Load().(string))
		if err != nil {
			http.Error(w, "missing", 404)
			return
		}
		defer f.Close()
		http.ServeContent(&countedParquetResponse{ResponseWriter: w, bytes: &transferred}, r, "data.parquet", time.Time{}, f)
	}))
	defer server.Close()
	for _, population := range []int{12288, 196608} {
		for _, group := range []int{122880, 8192, 2048} {
			path := filepath.Join(t.TempDir(), "data.parquet")
			current.Store(path)
			start := time.Now()
			_, err := writer.Exec(fmt.Sprintf(`COPY (SELECT (i%%3)::VARCHAR||'/'||lpad((i//3)::VARCHAR,9,'0') record_id,sha256(i::VARCHAR)||sha256((i+1)::VARCHAR)||sha256((i+2)::VARCHAR)||sha256((i+3)::VARCHAR) payload FROM range(%d) r(i) ORDER BY record_id) TO %s (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE %d)`, population, bulkSQLLiteral(path), group))
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			prepare := time.Since(start).Seconds()
			for _, predicate := range []string{
				`record_id IN ('0/000000010','1/000000010','2/000000010') AND record_id>='0/000000010' AND record_id<='2/000000010'`,
				`(record_id='0/000000010' OR record_id='1/000000010' OR record_id='2/000000010')`,
			} {
				db := stageTestDB(t)
				configure(db)
				if _, err := db.Exec("SET memory_limit='512MiB'; SET threads=3; LOAD httpfs; SET enable_external_file_cache=false"); err != nil {
					t.Fatal(err)
				}
				transferred.Store(0)
				start = time.Now()
				var count, bytes int
				if err := db.QueryRow("SELECT count(*),sum(length(payload)) FROM read_parquet(?) WHERE "+predicate, server.URL+"/data.parquet").Scan(&count, &bytes); err != nil || count != 3 || bytes != 768 {
					t.Fatal(count, bytes, err)
				}
				t.Logf("sparse_layout rows=%d row_group=%d stored_bytes=%d preparation_seconds=%.6f query_seconds=%.6f http_bytes=%d predicate=%s", population, group, info.Size(), prepare, time.Since(start).Seconds(), transferred.Load(), predicate)
				db.Close()
			}
		}
	}
}
