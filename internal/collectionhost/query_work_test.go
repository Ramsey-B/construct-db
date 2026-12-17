package collectionhost

import (
	"context"
	"database/sql"
	"fmt"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/testutil/querywork"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

type queryHTTPWork = querywork.HTTPWork
type queryWorkMeter struct{ querywork.Meter }

func (m *queryWorkMeter) context(ctx context.Context) context.Context {
	ctx = lakerecords.WithQueryDBObserver(ctx, m.Connection)
	return lakerecords.WithQueryStatementObserver(ctx, m.Statement)
}
func (m *queryWorkMeter) connection(db *sql.DB, purpose string) func() {
	return m.Connection(db, purpose)
}
func (m *queryWorkMeter) take(ctx context.Context, endpoint string) (querywork.Report, error) {
	return m.Take(ctx, endpoint)
}
func TestQueryHTTPWorkCounter(t *testing.T) {
	var w queryHTTPWork
	for _, row := range [][4]string{
		{"HEAD", "http://local/a.parquet", "OK_200", `{"Content-Length":"100000"}`},
		{"GET", "http://local/a.parquet", "PartialContent_206", `{"Content-Length":"13"}`},
		{"GET", "http://local/a.avro", "OK_200", `{"content-length":"7"}`},
		{"GET", "http://local/a.json", "OK_200", `{"Content-Length":"2"}`},
		{"GET", "http://local/unknown", "OK_200", `{"Content-Length":"3"}`},
	} {
		if err := w.Add(row[0], row[1], row[2], row[3]); err != nil {
			t.Fatal(err)
		}
	}
	if w.GET != 4 || w.HEAD != 1 || w.BodyBytes != 25 || w.ParquetBytes != 13 || w.MetadataBytes != 9 || w.OtherBytes != 3 {
		t.Fatal(w)
	}
	if w.ParquetGET != 1 || w.ManifestGET != 1 || w.MetadataGET != 1 || w.OtherGET != 1 {
		t.Fatal("request classes", w)
	}
	for _, row := range [][4]string{
		{"GET", "http://local/a", "OK_200", `{}`},
		{"GET", "http://local/a", "OK_200", `{"Content-Length":"-1"}`},
		{"GET", "http://local/a", "OK_200", `{"Content-Length":"1","content-length":"1"}`},
		{"GET", "http://local/a", "OK_200", `{"Content-Length":"9223372036854775807"}`},
		{"GET", "http://local/a", "NotFound_404", `{"Content-Length":"0"}`},
		{"PUT", "http://local/a", "OK_200", `{"Content-Length":"0"}`},
	} {
		if err := w.Add(row[0], row[1], row[2], row[3]); err == nil {
			t.Fatal("accepted unmeasured request", row[0], row[2])
		}
	}
}

// Oracle compares successful logged body lengths to actual server writes and
// verifies that HEADs and earlier uses of the same connection are not counted.
func TestQueryWorkHTTPBytes(t *testing.T) {
	if os.Getenv("PREPARED_HOST_TEST") != "1" {
		t.Skip("cached container HTTP extension")
	}
	c := envConfig(t, map[string]string{"LAKE_EXTENSION_DIRECTORY": os.Getenv("LAKE_EXTENSION_DIRECTORY")})
	db, err := c.queryOpener()(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var sent atomic.Int64
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "13")
		if r.Method == "GET" {
			n, _ := fmt.Fprint(w, "fixture bytes")
			sent.Add(int64(n))
		}
	}))
	defer s.Close()
	m := &queryWorkMeter{}
	for i := 0; i < 2; i++ {
		before := sent.Load()
		finish := m.connection(db, "oracle")
		var n int
		if err := db.QueryRow("SELECT octet_length(content) FROM read_blob(?)", fmt.Sprintf("%s/fixture-%d", s.URL, i)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		finish()
		work, err := m.take(context.Background(), "")
		if err != nil || n != 13 || work.DuckDB["oracle"].BodyBytes != sent.Load()-before || work.DuckDB["oracle"].GET != 1 {
			t.Fatal(work, err)
		}
	}
	finish := m.connection(db, "idle")
	finish()
	work, err := m.take(context.Background(), "")
	if err != nil || work.DuckDB["idle"].BodyBytes != 0 || work.DuckDB["idle"].GET != 0 {
		t.Fatal("prior request leaked", work, err)
	}
}
