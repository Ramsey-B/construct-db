package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

// First finite physical-layout comparison, deliberately NOT a deployment
// decision. Same scalar population/equality at 96 fields; no profile/proof
// columns, Iceberg commits, S3 requests or mutation/backfill work are modeled.
// The separate bucket tests qualify those access semantics on the real adapter.
func TestRelationshipFieldValueLayouts(t *testing.T) {
	if testing.Short() {
		t.Skip("finite Parquet layout experiment")
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dir := t.TempDir()
	if _, err = db.ExecContext(ctx, `SET memory_limit='256MB'; SET threads=2; SET preserve_insertion_order=false`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "SET temp_directory='"+strings.ReplaceAll(dir, "'", "''")+"'"); err != nil {
		t.Fatal(err)
	}
	var fields []string
	for i := 0; i < 96; i++ {
		fields = append(fields, fmt.Sprintf("'f%03d',md5('%d:'||i::VARCHAR)", i, i))
	}
	_, err = db.ExecContext(ctx, "CREATE TABLE input AS SELECT 'tenant' tenant,'collection' collection,i record_id,1::BIGINT revision,json_object("+strings.Join(fields, ",")+") doc FROM range(5000) t(i)")
	if err != nil {
		t.Fatal(err)
	}
	var wide []string
	var paths []string
	for i := 0; i < 96; i++ {
		paths = append(paths, fmt.Sprintf("'/f%03d'", i))
		wide = append(wide, fmt.Sprintf("vals[%d] f%03d", i+1, i))
	}
	for _, layout := range []struct{ name, build, read string }{
		{"raw", "SELECT * FROM input", "SELECT json_extract_string(doc,'/f095') key_0 FROM read_parquet('%s')"},
		{"wide", "WITH extracted AS MATERIALIZED (SELECT tenant,collection,record_id,revision,json_extract_string(doc,[" + strings.Join(paths, ",") + "]) vals FROM input) SELECT tenant,collection,record_id,revision," + strings.Join(wide, ",") + " FROM extracted", "SELECT f095 key_0 FROM read_parquet('%s')"},
		{"field_value", "", "SELECT typed_value key_0 FROM read_parquet('%s') WHERE field_path='f095' AND kind='string'"},
	} {
		path := filepath.Join(dir, layout.name+".parquet")
		safe := strings.ReplaceAll(path, "'", "''")
		start := time.Now()
		var bytes int64
		files := 0
		copyFile := func(query, destination string) {
			if _, e := db.ExecContext(ctx, "COPY ("+query+") TO '"+strings.ReplaceAll(destination, "'", "''")+"' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)"); e != nil {
				t.Fatal(e)
			}
			info, e := os.Stat(destination)
			if e != nil {
				t.Fatal(e)
			}
			bytes += info.Size()
			files++
		}
		if layout.name == "field_value" {
			// Bound the sorting/writer population by field. A global 480k-value
			// sort intermittently exceeded this budget. Count the 96 small files:
			// their request/catalog overhead is a real tradeoff, not free speed.
			if _, err = db.ExecContext(ctx, "CREATE TEMP TABLE field_values AS SELECT tenant,collection,record_id,revision,json_extract_string(doc,["+strings.Join(paths, ",")+"]) vals FROM input"); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 96; i++ {
				path = filepath.Join(dir, fmt.Sprintf("field_value_%03d.parquet", i))
				copyFile(fmt.Sprintf("SELECT tenant,collection,record_id,revision,'f%03d' field_path,'string' kind,NULL::BIGINT element_ordinal,vals[%d] typed_value FROM field_values ORDER BY typed_value", i, i+1), path)
			}
			safe = strings.ReplaceAll(path, "'", "''") // requested f095 partition only
			if _, err = db.ExecContext(ctx, "DROP TABLE field_values"); err != nil {
				t.Fatal(err)
			}
		} else {
			copyFile(layout.build, path)
		}
		build := time.Since(start)
		q := querySQL{validationText: "compiled", evidenceCTEs: []string{
			"left_keyed AS (SELECT md5('95:'||i::VARCHAR) key_0 FROM range(100) t(i))",
			"right_keyed AS (" + fmt.Sprintf(layout.read, safe) + ")",
		}, evidenceCoverage: []string{"SELECT 0 blocked"}, evidenceInvalid: "0"}
		// Every mode must measure the same exact 100-value subset. First and
		// repeated reads are reported separately, not called cold-cache IO.
		var timings []time.Duration
		for trial := 0; trial < 3; trial++ {
			start = time.Now()
			p, e := executeRelationshipProbe(ctx, db, q, schemacatalog.RelationshipProbe{Side: "left", MaxKeys: 128, Definition: schemacatalog.RelationDefinition{Pairs: []schemacatalog.RelationPair{{}}}})
			if e != nil || p.Status != "exact" || p.MatchedDistinct == nil || *p.MatchedDistinct != 100 {
				t.Fatal(layout.name, p, e)
			}
			timings = append(timings, time.Since(start))
		}
		t.Logf("layout=%s rows=5000 fields=96 logical_values=480000 parquet_bytes=%d files=%d build=%s membership_trials=%v exact_matches=100 memory_limit=256MB threads=2", layout.name, bytes, files, build, timings)
	}
}
