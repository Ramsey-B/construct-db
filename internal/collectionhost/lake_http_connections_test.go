package collectionhost

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Uses the deployed extension, a real HTTP server and distinct Parquet URLs.
// This measures connection reuse, not data caching or a mocked opener.
func TestLakeHTTPConnectionReuse(t *testing.T) {
	if os.Getenv("LAKE_HTTP_CONNECTION_TEST") != "1" {
		t.Skip("requires the pinned HTTP/Iceberg extensions")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	local, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	path := filepath.Join(t.TempDir(), "fixture.parquet")
	if _, err = local.ExecContext(ctx, "COPY (SELECT i::BIGINT AS n FROM range(24) t(i)) TO "+literal(path)+" (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, caching := range []bool{false, true} {
		t.Run(fmt.Sprint(caching), func(t *testing.T) {
			var connections, requests atomic.Int64
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				http.ServeContent(w, r, "fixture.parquet", time.Unix(1, 0), bytes.NewReader(data))
			}))
			server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			server.Start()
			defer server.Close()
			c := Config{Extensions: os.Getenv("LAKE_EXTENSION_DIRECTORY"), S3Endpoint: server.URL, Region: "us-east-1", AccessKey: "test", SecretKey: "test"}
			db, err := c.queryOpener()(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			// The enabled arm exercises the production opener's default. The
			// disabled control preserves the measured prior transport behavior.
			var enabled bool
			if err = db.QueryRowContext(ctx, "SELECT current_setting('httpfs_connection_caching')").Scan(&enabled); err != nil || !enabled {
				t.Fatalf("production connection reuse disabled: %v %v", enabled, err)
			}
			if !caching {
				if _, err = db.ExecContext(ctx, "SET httpfs_connection_caching=false"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = db.ExecContext(ctx, "SET enable_external_file_cache=false"); err != nil {
				t.Fatal(err)
			}
			var files []string
			for i := 0; i < 128; i++ {
				files = append(files, literal(fmt.Sprintf("%s/%d.parquet", server.URL, i)))
			}
			var total int64
			if err = db.QueryRowContext(ctx, "SELECT sum(n)::BIGINT FROM read_parquet(["+strings.Join(files, ",")+"])").Scan(&total); err != nil {
				t.Fatal(err)
			}
			if total != 128*276 || requests.Load() < 128 {
				t.Fatalf("incomplete reads: sum=%d requests=%d", total, requests.Load())
			}
			t.Logf("files=128 requests=%d connections=%d exact_sum=%d", requests.Load(), connections.Load(), total)
			if caching && connections.Load() > 16 {
				t.Fatal("connection count grows with file count despite pooling")
			}
		})
	}
}
