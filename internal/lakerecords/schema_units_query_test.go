package lakerecords

import (
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestSelectSchemaPhysicalPageBoundsPayloadBytes(t *testing.T) {
	candidates := []schemaPhysicalPageRow{{position: 0, rawBytes: 4}, {position: 1, rawBytes: 4}, {position: 2, rawBytes: 4}}
	selected, done, err := selectSchemaPhysicalPage(candidates, 3, 8)
	if err != nil || done || len(selected) != 2 || selected[1].position != 1 {
		t.Fatalf("byte-bounded selection = %+v done=%v err=%v", selected, done, err)
	}
	if _, _, err = selectSchemaPhysicalPage([]schemaPhysicalPageRow{{rawBytes: 9}}, 1, 8); !errors.Is(err, ErrQueryBudget) {
		t.Fatalf("oversized record accepted: %v", err)
	}
}

func TestSchemaPhysicalUnitPagePreservesBoundsAndOrder(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(`SET threads=2; SET memory_limit='256MB'; SET preserve_insertion_order=false;
CREATE TABLE source(tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR);`); err != nil {
		t.Fatal(err)
	}
	type fixture struct {
		tenant, collection, id, raw string
		deleted                     bool
	}
	fixtures := []fixture{
		{"tenant", "devices", "a", `{"v":1}`, false},
		{"tenant", "devices", "deleted", `{"v":2}`, true},
		{"other", "devices", "other", `{"v":3}`, false},
		{"tenant", "devices", "c", `{"v":4}`, false},
		{"tenant", "devices", "d", `{"v":"` + strings.Repeat("x", 20<<10) + `"}`, false},
	}
	for _, row := range fixtures {
		if _, err = db.Exec(`INSERT INTO source VALUES(?,?,?,?,?,?,?)`, row.tenant, row.collection, row.id, 1, row.deleted, []byte(row.raw), hashString(row.raw)); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "source.parquet")
	if _, err = db.Exec(`COPY source TO '` + sqlString(path) + `' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2)`); err != nil {
		t.Fatal(err)
	}
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	file := &schemaFile{Path: path, Records: int64(len(fixtures))}
	const source = "read_parquet(?,file_row_number=true)"
	args := []any{path}
	page, err := schemaPhysicalSourcePage(t.Context(), db, file, collection, 0, 2, source, args)
	if err != nil || page.Done || page.Cursor != "row:4" || len(page.Records) != 2 || page.Records[0].ID != "a" || page.Records[1].ID != "c" {
		t.Fatalf("first page = %+v err=%v", page, err)
	}
	page, err = schemaPhysicalSourcePage(t.Context(), db, file, collection, 4, 2, source, args)
	if err != nil || !page.Done || page.Cursor != "row:5" || len(page.Records) != 1 || page.Records[0].ID != "d" {
		t.Fatalf("second page has %d records, cursor %s, done %t, err %v", len(page.Records), page.Cursor, page.Done, err)
	}
	for _, start := range []int64{3, 4} {
		direct, ok, err := schemaSmallPhysicalPage(t.Context(), db, file, collection, start, 1, source, args)
		original, originalErr := schemaHydratedPhysicalPage(t.Context(), db, file, collection, start, 1, source, args)
		if !ok || err != nil || originalErr != nil || !reflect.DeepEqual(direct, original) {
			t.Fatalf("single-read page diverged at position %d: direct %v fallback %v", start, err, originalErr)
		}
	}
	if _, ok, err := schemaSmallPhysicalPage(t.Context(), db, file, collection, 3, schemacatalog.InferencePageRecords, source, args); ok || err != nil {
		t.Fatalf("wide row did not request bounded hydration: ok=%t err=%v", ok, err)
	}
	page, err = schemaPhysicalSourcePage(t.Context(), db, file, collection, 3, schemacatalog.InferencePageRecords, source, args)
	if err != nil || !page.Done || len(page.Records) != 2 || string(page.Records[1].Raw) != fixtures[4].raw {
		t.Fatalf("wide hydration has %d records, done %t, err %v", len(page.Records), page.Done, err)
	}
	short := *file
	short.Records--
	if _, err = schemaPhysicalSourcePage(t.Context(), db, &short, collection, 3, 2, source, args); !errors.Is(err, ErrEvidence) {
		t.Fatalf("understated physical tail accepted: %v", err)
	}
}
