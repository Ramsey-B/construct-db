//go:build trinointerop

package trino

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

// Keep the lightweight HTTP adapter independent of CGO. This explicit test tag
// qualifies the retained DuckDB writer/reader against the new Trino calculation.
func TestCountSummaryDuckDBInterop(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires local Trino summary stack and DuckDB extensions")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	bootstrapSummaryLake(t, ctx)
	client, err := New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	objects, err := url.Parse(os.Getenv("TRINO_SUMMARY_TEST_OBJECTS"))
	if err != nil {
		t.Fatal(err)
	}
	exec := func(s string) {
		t.Helper()
		if _, e := db.ExecContext(ctx, s); e != nil {
			t.Fatalf("DuckDB %s: %v", s, e)
		}
	}
	for _, s := range []string{
		"SET extension_directory=" + literal(os.Getenv("LAKE_EXTENSION_DIRECTORY")),
		"SET autoinstall_known_extensions=false", "SET threads=2", "SET memory_limit='256MB'",
		"SET max_temp_directory_size='256MB'", "LOAD httpfs", "LOAD iceberg",
		"CREATE SECRET summary_s3 (TYPE S3, KEY_ID 'count-task-test', SECRET 'count-task-local-test', REGION 'us-east-1', ENDPOINT " + literal(objects.Host) + ", URL_STYLE 'path', USE_SSL " + fmt.Sprint(objects.Scheme == "https") + ")",
		"ATTACH 'trino-summary' AS lake (TYPE iceberg, ENDPOINT " + literal(os.Getenv("TRINO_SUMMARY_TEST_CATALOG")+"/catalog") + ", AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', REMOVE_FILES_ON_DELETE false)",
	} {
		exec(s)
	}
	schema := fmt.Sprintf("interop_%d", time.Now().UnixNano())
	table := func(n string) TableName { return TableName{"lake", schema, n} }
	name := func(n string) string { s, _ := table(n).sql(); return s }
	exec("CREATE SCHEMA lake." + schema)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log("retained failed interop schema", schema)
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, n := range []string{"fields", "vals", "members", "source"} {
			if _, e := client.Query(cleanup, "DROP TABLE IF EXISTS "+name(n)); e != nil {
				t.Error(e)
			}
		}
		if _, e := client.Query(cleanup, "DROP SCHEMA lake."+schema); e != nil {
			t.Error(e)
		}
	})
	exec("CREATE TABLE " + name("source") + ` AS SELECT 'tenant' tenant,'ns' namespace,'arbitrary' collection,
 'owners[]' field_id,'string' value_type,'k1' digest_key_id,
 sha256(value) value_digest,record_id,occurrence_count,false known_noise
 FROM (VALUES ('a','r1',2::BIGINT),('b','r1',1::BIGINT),('a','r2',1::BIGINT)) v(value,record_id,occurrence_count)`)
	exec("INSERT INTO " + name("source") + " SELECT 'tenant','ns','arbitrary','owners[]','string','k1',sha256('a'),'r1',3,false")
	result, err := client.Query(ctx, `SELECT snapshot_id FROM "lake"."`+schema+`"."source$history" ORDER BY made_current_at DESC LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := singleInt(result)
	if err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO " + name("source") + " SELECT 'tenant','ns','arbitrary','owners[]','string','k1',sha256('a'),'later',99,false")
	out, err := StageCountSummary(ctx, client, SummaryInput{Tenant: "tenant", Namespace: "ns", Sources: []SummarySource{{table("source"), cut, ""}}}, SummaryStage{table("members"), table("vals"), table("fields")}, func(string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	var got [7]int64
	err = db.QueryRowContext(ctx, "SELECT keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM "+name("fields")).Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5], &got[6])
	if err != nil || got != [7]int64{2, 7, 3, 2, 1, 2, 2} {
		t.Fatal(got, err)
	}
	var aMembers, aOccurrences, bMembers, bOccurrences int64
	if err = db.QueryRowContext(ctx, "SELECT memberships,occurrences FROM "+name("vals")+" WHERE value_digest=sha256('a')").Scan(&aMembers, &aOccurrences); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, "SELECT memberships,occurrences FROM "+name("vals")+" WHERE value_digest=sha256('b')").Scan(&bMembers, &bOccurrences); err != nil {
		t.Fatal(err)
	}
	if aMembers != 2 || aOccurrences != 6 || bMembers != 1 || bOccurrences != 1 {
		t.Fatal(aMembers, aOccurrences, bMembers, bOccurrences)
	}
	t.Logf("DuckDB -> pinned Trino summary -> DuckDB: all values and seven statistics exact; %d statements", len(out.Queries))
	// Do not suppress this known compatibility failure or reinterpret successful
	// business-data reads as full metadata interoperability.
	t.Run("ManifestMetadata", func(t *testing.T) {
		if _, err = client.Query(ctx, `SELECT count(*) FROM "lake"."`+schema+`"."source$manifests"`); err != nil {
			t.Fatal(err)
		}
	})
}
