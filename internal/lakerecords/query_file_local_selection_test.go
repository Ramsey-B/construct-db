package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Transport regression for the association lost by flattening routed files.
// Every file spans every prefix, but each exact ID belongs to only one file.
// This is a physical component test; real publication is qualified separately.
func TestFileLocalSelectionPruning(t *testing.T) {
	writer := stageTestDB(t)
	load := func(db *sql.DB) error {
		if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
			if _, err := db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
				return err
			}
		}
		_, err := db.Exec("LOAD httpfs; SET enable_external_file_cache=false; SET threads=3; SET memory_limit='512MiB'")
		return err
	}
	if err := load(writer); err != nil {
		t.Skipf("cached httpfs required: %v", err)
	}
	paths := map[string]string{}
	var bytes, gets atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, ok := paths[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		f, err := os.Open(path)
		if err != nil {
			http.Error(w, "missing", 404)
			return
		}
		defer f.Close()
		if r.Method == "GET" {
			gets.Add(1)
		}
		http.ServeContent(&countedParquetResponse{ResponseWriter: w, bytes: &bytes}, r, "data.parquet", time.Time{}, f)
	}))
	defer server.Close()
	var ids, files []string
	var groups []projectionFileSelection
	const population = 98304
	for file := 0; file < 3; file++ {
		path := filepath.Join(t.TempDir(), "file.parquet")
		// Deliberately small groups expose the routing error. This reusable
		// transport oracle does not select the production writer's default.
		statement := fmt.Sprintf(`COPY (SELECT (i%%3)::VARCHAR||'/'||lpad((i*3+%d)::VARCHAR,9,'0') record_id,sha256(i::VARCHAR)||sha256((i+1)::VARCHAR)||sha256((i+2)::VARCHAR)||sha256((i+3)::VARCHAR) payload FROM range(%d) r(i) ORDER BY record_id) TO %s (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)`, file, population, bulkSQLLiteral(path))
		if _, err := writer.Exec(statement); err != nil {
			t.Fatal(err)
		}
		url := fmt.Sprintf("/%d.parquet", file)
		paths[url] = path
		files = append(files, server.URL+url)
		// Different prefix in each file, same interior offset, globally unique.
		i := population/2 + file
		id := fmt.Sprintf("%d/%09d", i%3, i*3+file)
		ids = append(ids, id)
		groups = append(groups, projectionFileSelection{location: server.URL + url, ids: []string{id}})
	}
	var flatBytes, flatGET int64
	for _, local := range []bool{false, true} {
		db := stageTestDB(t)
		if err := load(db); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("SET VARIABLE selection_files=?::VARCHAR[]", files); err != nil {
			t.Fatal(err)
		}
		s := TableSnapshot{projectionArtifact: &projectionArtifact{FileCount: 3}, artifactFilesVariable: "selection_files", selectionIDs: ids}
		if local {
			s.artifactFileSelections = groups
		}
		q := querySQL{}
		source := artifactReadSource(s, q.param)
		statement := "SELECT count(*),sum(length(payload)) FROM " + source + " WHERE TRUE" + selectionPredicate(ids, q.param)
		bound, err := bindQueryStatement(statement, q.args)
		if err != nil {
			t.Fatal(err)
		}
		bytes.Store(0)
		gets.Store(0)
		var count, length int
		if err := db.QueryRowContext(context.Background(), bound.text, bound.args...).Scan(&count, &length); err != nil || count != 3 || length != 768 {
			t.Fatal(count, length, err)
		}
		t.Logf("file_local_pruning local=%t records=%d exact=true bytes=%d gets=%d", local, population*3, bytes.Load(), gets.Load())
		if !local {
			flatBytes, flatGET = bytes.Load(), gets.Load()
		} else if bytes.Load() <= 0 || bytes.Load() > flatBytes/2 || gets.Load() > flatGET {
			t.Fatal("ID-to-file association did not bound physical access", bytes.Load(), flatBytes, gets.Load(), flatGET)
		}
		if local {
			// Missing query capability cannot reuse a previous narrow relation.
			s.selectionIDs = nil
			if strings.Contains(artifactReadSource(s, q.param), "UNION ALL") {
				t.Fatal("selection survived missing capability")
			}
		}
	}
}
