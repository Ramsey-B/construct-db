// Package lakecontract tests the portable representation before catalog integration.
// These tests use local Parquet, not Iceberg, MinIO, Aurora, or a model provider.
package lakecontract

import (
	"bytes"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

func TestPortableRepresentation(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// No downloads or extension autoinstall in the default regression suite.
	exec("SET autoinstall_known_extensions = false")
	var version string
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != "v1.5.5" {
		t.Fatalf("review the common-format compatibility matrix before changing DuckDB: got %s", version)
	}
	t.Logf("DuckDB runtime: %s; local Parquet only", version)

	// Projection columns here are fixture-supplied. This is not a schema inference
	// implementation. Arrays stay LIST<STRUCT>, not independently flattened lists.
	exec(`CREATE TABLE records (
		tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR,
		revision BIGINT, raw_bytes BLOB,
		p_items STRUCT(name VARCHAR, version VARCHAR)[],
		p_items_state VARCHAR
	)`)
	raw := []byte(" {\n  \"Name\":\"é\", \"name\":\"\\u00e9\", \"n\":9007199254740993, \"decimal\":1.2300,\n  \"items\":[{\"name\":\"editor\",\"version\":\"1\"},{\"name\":\"other\",\"version\":\"2\"}]\n}\n")
	exec(`INSERT INTO records VALUES ('t1','assets','trap',1,?,
		[{'name':'editor','version':'1'}, {'name':'other','version':'2'}], 'present')`, raw)
	exec(`INSERT INTO records VALUES ('t1','assets','match',1,?,
		[{'name':'editor','version':'2'}, {'name':'editor','version':'2'}], 'present')`, []byte(`{"items":[{"name":"editor","version":"2"},{"name":"editor","version":"2"}]}`))
	exec(`INSERT INTO records VALUES
		('t1','assets','missing',1,CAST('{}' AS BLOB),NULL,'missing'),
		('t1','assets','null',1,CAST('{"items":null}' AS BLOB),NULL,'null'),
		('t1','assets','empty',1,CAST('{"items":[]}' AS BLOB),[],'present'),
		('t1','assets','wrong-type',1,CAST('{"items":true}' AS BLOB),NULL,'type_mismatch'),
		('t2','assets','match',1,CAST('{}' AS BLOB),[{'name':'editor','version':'2'}],'present')`)
	path := filepath.Join(t.TempDir(), "records.parquet")
	quoted := "'" + strings.ReplaceAll(path, "'", "''") + "'"
	exec("COPY records TO " + quoted + " (FORMAT PARQUET, COMPRESSION ZSTD)")
	exec("DROP TABLE records")
	exec("CREATE VIEW records AS SELECT * FROM read_parquet(" + quoted + ")")

	t.Run("raw_bytes", func(t *testing.T) {
		var got []byte
		if err := db.QueryRow("SELECT raw_bytes FROM records WHERE tenant_id='t1' AND record_id='trap'").Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, raw) {
			t.Fatal("original JSON bytes changed across Parquet round trip")
		}
	})
	t.Run("same_element_and_parent_count", func(t *testing.T) {
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM records r
			WHERE tenant_id='t1' AND EXISTS (
				SELECT 1 FROM UNNEST(r.p_items) AS a(item)
				WHERE item.name='editor' AND item.version='2'
			)`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Fatalf("array cross-element, duplicate-element or tenant leakage: got %d parents, want 1", count)
		}
	})
	t.Run("distinct_states", func(t *testing.T) {
		for id, want := range map[string]string{
			"missing": "missing", "null": "null", "empty": "present", "wrong-type": "type_mismatch",
		} {
			var got string
			if err := db.QueryRow("SELECT p_items_state FROM records WHERE tenant_id='t1' AND record_id=?", id).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("%s: got %q, want %q", id, got, want)
			}
		}
	})
}
