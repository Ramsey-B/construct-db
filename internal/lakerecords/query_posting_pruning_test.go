package lakerecords

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// Transport oracle for the posting SQL, not Iceberg metadata or capacity proof.
// Fresh readers see the same sorted Parquet bytes. Retain the original IN-only
// predicate as a test oracle, not a second production implementation.
func TestPostingSelectionPruning(t *testing.T) {
	if os.Getenv("LAKE_EXTENSION_DIRECTORY") == "" {
		t.Skip("run with cached container httpfs extension")
	}
	ctx := context.Background()
	writer := stageTestDB(t)
	file := filepath.Join(t.TempDir(), "postings.parquet")
	_, err := writer.Exec(`COPY (SELECT 't' tenant,'ns' namespace,'c' collection,'f' field_id,
'string' value_type,'key' digest_key_id,lpad(to_hex(i),64,'0') value_digest,
md5(i::VARCHAR) record_id,1::BIGINT record_revision FROM range(270000) r(i) ORDER BY value_digest)
TO ` + bulkSQLLiteral(file) + ` (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)`)
	if err != nil {
		t.Fatal(err)
	}
	var transferred atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, err := os.Open(file)
		if err != nil {
			http.Error(w, "missing fixture", http.StatusNotFound)
			return
		}
		defer f.Close()
		http.ServeContent(&countedParquetResponse{ResponseWriter: w, bytes: &transferred}, r, "postings.parquet", time.Time{}, f)
	}))
	defer server.Close()
	// Nonconsecutive, deliberately unsorted probes; a range alone would admit
	// extra records. The caller's slice must not be changed by the optimization.
	digests := []string{fmt.Sprintf("%064X", 135005), fmt.Sprintf("%064X", 135001), fmt.Sprintf("%064X", 135003)}
	original := slices.Clone(digests)
	var expected []string
	var broad int64
	for _, arm := range []string{"in_only", "selective"} {
		db := stageTestDB(t)
		db.SetMaxOpenConns(1)
		_, err := db.Exec("SET extension_directory=" + bulkSQLLiteral(os.Getenv("LAKE_EXTENSION_DIRECTORY")) + "; LOAD httpfs; SET enable_external_file_cache=false")
		if err != nil {
			t.Fatal(err)
		}
		source := "SELECT * FROM read_parquet(" + bulkSQLLiteral(server.URL+"/postings.parquet") + ")"
		if _, err := db.Exec("CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE " + source); err != nil {
			t.Fatal(err)
		}
		transferred.Store(0)
		var ids []string
		complete := true
		if arm == "in_only" {
			rows, e := db.QueryContext(ctx, `SELECT CASE WHEN octet_length(encode(record_id))<=4096 THEN record_id END,record_revision
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type=? AND digest_key_id=? AND value_digest IN (?,?,?) LIMIT 257`, "unused", 1, "t", "ns", "c", "f", "string", "key", digests[0], digests[1], digests[2])
			if e != nil {
				t.Fatal(e)
			}
			for rows.Next() {
				var id string
				var revision int64
				if e := rows.Scan(&id, &revision); e != nil || revision != 1 {
					t.Fatal(e, revision)
				}
				ids = append(ids, id)
			}
			err = rows.Err()
			rows.Close()
		} else {
			ids, complete, err = readPostingSelections(ctx, db, TableSnapshot{MetadataLocation: "unused", SnapshotID: 1}, fieldvalue.Scope{Tenant: "t", Namespace: "ns", Collection: "c"}, "f", "string", digests, "key")
		}
		if err != nil || !complete || len(ids) != 3 || !slices.Equal(digests, original) {
			t.Fatal(arm, ids, complete, err)
		}
		slices.Sort(ids)
		bytes := transferred.Load()
		t.Logf("posting_pruning arm=%s rows=%d http_bytes=%d", arm, len(ids), bytes)
		if arm == "in_only" {
			expected, broad = ids, bytes
		} else if !slices.Equal(ids, expected) || bytes <= 0 || bytes*4 >= broad {
			t.Fatal("posting lookup did not prune unrelated groups", ids, bytes, broad)
		}
	}
}
