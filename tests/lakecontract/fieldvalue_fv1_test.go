package lakecontract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"
)

// TestLakeFieldValueFV1Mutation exercises the selected current-state mechanism
// through the real Iceberg REST catalog and configured object store. The same
// test runs against MinIO and Amazon S3. Replacement/delete use Iceberg v2
// merge-on-read positional deletes; direct table reads therefore expose only
// current occurrences without an application-level latest-revision join.
func TestLakeFieldValueFV1Mutation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV1_ICEBERG") != "1" {
		t.Skip("explicit FV1 Iceberg/object-store mutation qualification")
	}
	const (
		records  = int64(10_000)
		fields   = int64(96)
		changed  = int64(128)
		replaced = int64(96)
	)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	warehouse := bootstrapLake(t)
	db := fieldValueDB(t, ctx, warehouse)
	lakeExec(t, db, "CREATE SCHEMA lake.fieldvalue")

	columns := `(tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,
		record_id VARCHAR,record_revision BIGINT,content_proof VARCHAR,table_uuid VARCHAR,
		source_snapshot VARCHAR,value_type VARCHAR,value_digest VARCHAR,digest_key_id VARCHAR,
		array_field_lineage VARCHAR,array_ordinal_lineage VARCHAR,lineage_depth INTEGER,
		occurrence_count BIGINT,extraction_version VARCHAR,normalization_version VARCHAR)`
	properties := ` WITH ('format-version'='2','write.parquet.compression-codec'='zstd',
		'write.metadata.delete-after-commit.enabled'='false')`
	lakeExec(t, db, "CREATE TABLE lake.fieldvalue.layout_a "+columns+properties)
	lakeExec(t, db, "CREATE TABLE lake.fieldvalue.layout_b "+columns+" PARTITIONED BY (bucket(16,field_id))"+properties)

	seed := fmt.Sprintf(`SELECT 'tenant','default','assets','field_'||lpad(f::VARCHAR,2,'0'),
		'record-'||lpad(r::VARCHAR,6,'0'),1,md5('record-'||r::VARCHAR),'table-assets',
		'snapshot-1','string',md5('value:'||f::VARCHAR||':'||r::VARCHAR),'key-v1',
		'','',0,1,'field-occurrence-v1','typed-equality-v1'
		FROM range(%d) records(r),range(%d) fields(f)`, records, fields)
	for _, table := range []string{"layout_a", "layout_b"} {
		fieldValueResetHTTPStats(t, db)
		started := time.Now()
		lakeExec(t, db, "INSERT INTO lake.fieldvalue."+table+" "+seed)
		http := fieldValueReadHTTPStats(t, db)
		t.Logf("FV1_ICEBERG phase=seed layout=%s rows=%d elapsed=%s s3_requests=%d s3_get=%d s3_put=%d s3_head=%d s3_delete=%d", table, records*fields, time.Since(started), http.Total, http.Get, http.Put, http.Head, http.Delete)
	}

	type tableState struct {
		rows, bytes                                 int64
		dataFiles, positionDeletes, equalityDeletes int64
	}
	state := func(reader *sql.DB, table string) tableState {
		t.Helper()
		var out tableState
		if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM lake.fieldvalue."+table).Scan(&out.rows); err != nil {
			t.Fatal(err)
		}
		metadata := fieldValueTableMetadata(t, warehouse, "fieldvalue", table)
		files, err := reader.QueryContext(ctx, `SELECT file_path,content FROM iceberg_metadata(?) WHERE status!='DELETED'`, metadata.Location)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for files.Next() {
			var path, content string
			if err = files.Scan(&path, &content); err != nil {
				files.Close()
				t.Fatal(err)
			}
			paths = append(paths, path)
			switch content {
			case "POSITION_DELETES":
				out.positionDeletes++
			case "EQUALITY_DELETES":
				out.equalityDeletes++
			default:
				out.dataFiles++
			}
		}
		if err = files.Err(); err != nil {
			files.Close()
			t.Fatal(err)
		}
		files.Close()
		// Projecting only size keeps this to object metadata/range discovery; it
		// does not download each Parquet payload. The request cost is intentional
		// and included in the real object-store arm.
		for _, path := range paths {
			var size int64
			if err = reader.QueryRowContext(ctx, `SELECT size FROM read_blob(?)`, path).Scan(&size); err != nil {
				t.Fatal(err)
			}
			out.bytes += size
		}
		return out
	}
	before := make(map[string]tableState, 2)
	for _, table := range []string{"layout_a", "layout_b"} {
		fieldValueResetHTTPStats(t, db)
		got := state(db, table)
		before[table] = got
		if got.rows != records*fields || got.dataFiles < 1 || got.positionDeletes != 0 || got.equalityDeletes != 0 {
			t.Fatalf("unexpected %s seed state: %+v", table, got)
		}
		http := fieldValueReadHTTPStats(t, db)
		t.Logf("FV1_ICEBERG phase=baseline_read layout=%s s3_requests=%d s3_get=%d s3_put=%d s3_head=%d s3_delete=%d", table, http.Total, http.Get, http.Put, http.Head, http.Delete)
	}

	insert := fmt.Sprintf(`INSERT INTO lake.fieldvalue.%%s
		SELECT 'tenant','default','assets','field_'||lpad(f::VARCHAR,2,'0'),
		'record-'||lpad(r::VARCHAR,6,'0'),2,md5('replacement-'||r::VARCHAR),'table-assets',
		'snapshot-2','string',md5('replacement:'||f::VARCHAR||':'||r::VARCHAR),'key-v1',
		'','',0,1,'field-occurrence-v1','typed-equality-v1'
		FROM range(%d) records(r),range(%d) fields(f)`, replaced, fields)
	for _, table := range []string{"layout_a", "layout_b"} {
		fieldValueResetHTTPStats(t, db)
		started := time.Now()
		lakeExec(t, db, "BEGIN")
		lakeExec(t, db, `DELETE FROM lake.fieldvalue.`+table+`
			WHERE record_id>='record-000000' AND record_id<'record-000128'`)
		lakeExec(t, db, fmt.Sprintf(insert, table))
		lakeExec(t, db, "COMMIT")
		http := fieldValueReadHTTPStats(t, db)
		t.Logf("FV1_ICEBERG phase=mutation layout=%s deleted_occurrences=%d inserted_occurrences=%d elapsed=%s s3_requests=%d s3_get=%d s3_put=%d s3_head=%d s3_delete=%d", table, changed*fields, replaced*fields, time.Since(started), http.Total, http.Get, http.Put, http.Head, http.Delete)
	}

	// A fresh attachment proves catalog/object-store reads, not transaction-local
	// visibility. It also matches the independent-reader behavior used by the API.
	reader := fieldValueDB(t, ctx, warehouse)
	wantRows := records*fields - changed*fields + replaced*fields
	for _, table := range []string{"layout_a", "layout_b"} {
		fieldValueResetHTTPStats(t, reader)
		started := time.Now()
		after := state(reader, table)
		var oldChanged, replacementRows int64
		if err := reader.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE record_revision=1 AND record_id>='record-000000' AND record_id<'record-000128'),
			count(*) FILTER(WHERE record_revision=2) FROM lake.fieldvalue.`+table).Scan(&oldChanged, &replacementRows); err != nil {
			t.Fatal(err)
		}
		if after.rows != wantRows || oldChanged != 0 || replacementRows != replaced*fields || after.positionDeletes < 1 || after.equalityDeletes != 0 {
			t.Fatalf("inexact %s current state=%+v old=%d replacement=%d want=%d", table, after, oldChanged, replacementRows, wantRows)
		}
		addedBytes := after.bytes - before[table].bytes
		if addedBytes <= 0 || addedBytes >= before[table].bytes {
			t.Fatalf("%s mutation bytes not bounded: before=%d after=%d", table, before[table].bytes, after.bytes)
		}
		http := fieldValueReadHTTPStats(t, reader)
		t.Logf("FV1_ICEBERG phase=current layout=%s rows=%d data_files=%d position_delete_files=%d equality_delete_files=%d base_bytes=%d added_live_bytes=%d elapsed=%s exact=true current_head_join=false s3_requests=%d s3_get=%d s3_put=%d s3_head=%d s3_delete=%d",
			table, after.rows, after.dataFiles, after.positionDeletes, after.equalityDeletes,
			before[table].bytes, addedBytes, time.Since(started), http.Total, http.Get, http.Put, http.Head, http.Delete)
	}
	// The isolated runner has a hard 2-GiB cgroup. Release the two 1-GiB-capable
	// DuckDB engines before starting the independently bounded compactor process;
	// production workers likewise do not retain test seed engines.
	reader.Close()
	db.Close()

	// Compaction is optional maintenance: current reads above were already exact.
	// Layout A is intentionally not retried here: its one collection-wide group
	// exceeded both 2-GiB and 4-GiB compactor rungs on this exact population. That
	// rejects A for FV1. Layout B must drain every delete through bounded field
	// buckets under the original 2-GiB production-image limit.
	t.Log("FV1_ICEBERG phase=compaction layout=layout_a qualified=false reason=collection_wide_group_exceeded_4g selected=false")
	for _, table := range []string{"layout_b"} {
		started := time.Now()
		var rewritten, added, rewrittenBytes, removedDeletes int64
		var compactionOpens int
		var compactionReadBytes, compactionWriteBytes int64
		var verificationHTTP fieldValueHTTPStats
		var compacted tableState
		for turn := 0; turn < 20; turn++ {
			result := fieldValueCompact(t, ctx, warehouse, table, fmt.Sprintf("fv1-%s-%02d", table, turn))
			rewritten += int64(result.RemovedDataFiles)
			added += int64(result.AddedDataFiles)
			rewrittenBytes += result.InputBytes
			removedDeletes += int64(result.RemovedDeleteFiles)
			compactionOpens += result.TotalIO.Opens
			compactionReadBytes += result.TotalIO.ReadBytes
			compactionWriteBytes += result.TotalIO.WriteBytes
			fresh := fieldValueDB(t, ctx, warehouse)
			fieldValueResetHTTPStats(t, fresh)
			compacted = state(fresh, table)
			verificationHTTP.add(fieldValueReadHTTPStats(t, fresh))
			fresh.Close()
			if compacted.positionDeletes == 0 {
				break
			}
			if result.Noop {
				t.Fatalf("%s compaction left %d delete files after no-op", table, compacted.positionDeletes)
			}
		}
		if removedDeletes < 1 || compacted.rows != wantRows || compacted.positionDeletes != 0 || compacted.equalityDeletes != 0 {
			t.Fatalf("inexact %s compaction state=%+v rewrite=%d/%d bytes=%d removed_deletes=%d", table, compacted, rewritten, added, rewrittenBytes, removedDeletes)
		}
		t.Logf("FV1_ICEBERG phase=compaction layout=%s rewritten_files=%d added_files=%d rewritten_bytes=%d removed_delete_files=%d elapsed=%s exact=true correctness_depends_on_compaction=false object_opens=%d object_read_bytes=%d object_write_bytes=%d verification_s3_requests=%d verification_s3_get=%d verification_s3_put=%d verification_s3_head=%d verification_s3_delete=%d",
			table, rewritten, added, rewrittenBytes, removedDeletes, time.Since(started),
			compactionOpens, compactionReadBytes, compactionWriteBytes,
			verificationHTTP.Total, verificationHTTP.Get, verificationHTTP.Put, verificationHTTP.Head, verificationHTTP.Delete)
	}

	flavor := lakeTestS3Flavor()
	t.Logf("FV1_ICEBERG_RESULT warehouse=%s object_store=%s rows=%d fields=%d changed_records=%d replacement_records=%d selected_layout=B selected_mutation=iceberg-v2-position-delete-merge-on-read equality_delete_writer_selected=false immutable_delta_selected=false aurora_scalar_columns=true",
		warehouse, flavor, records, fields, changed, replaced)
}

// fieldValueDB uses the same catalog and object-store credential selection as
// the production record adapter. In particular, the AWS arm must use the
// instance credential chain and the externally supplied catalog origin rather
// than the Compose-only catalog/minio hostnames.
func fieldValueDB(t *testing.T, ctx context.Context, warehouse string) *sql.DB {
	t.Helper()
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	lakeExec(t, db, "SET memory_limit = '1GB'")
	lakeExec(t, db, "CALL enable_logging('HTTP')")
	return db
}

type fieldValueHTTPStats struct {
	Total, Get, Put, Head, Delete int64
}

func (s *fieldValueHTTPStats) add(other fieldValueHTTPStats) {
	s.Total += other.Total
	s.Get += other.Get
	s.Put += other.Put
	s.Head += other.Head
	s.Delete += other.Delete
}

func fieldValueResetHTTPStats(t *testing.T, db *sql.DB) {
	t.Helper()
	lakeExec(t, db, "CALL truncate_duckdb_logs()")
}

func fieldValueReadHTTPStats(t *testing.T, db *sql.DB) fieldValueHTTPStats {
	t.Helper()
	var out fieldValueHTTPStats
	bucket := lakeTestValue("LAKE_TEST_BUCKET", "lake-preflight")
	err := db.QueryRow(`SELECT count(*),
		count(*) FILTER (WHERE upper(request.type::VARCHAR)='GET'),
		count(*) FILTER (WHERE upper(request.type::VARCHAR)='PUT'),
		count(*) FILTER (WHERE upper(request.type::VARCHAR)='HEAD'),
		count(*) FILTER (WHERE upper(request.type::VARCHAR)='DELETE')
		FROM duckdb_logs_parsed('HTTP') WHERE request.url LIKE ?`, "%"+bucket+"%").Scan(
		&out.Total, &out.Get, &out.Put, &out.Head, &out.Delete)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func fieldValueCompact(t *testing.T, ctx context.Context, warehouse, table, operation string) compactResult {
	t.Helper()
	binary := os.Getenv("LAKE_COMPACTION_TEST_BINARY")
	if binary == "" {
		binary = os.Getenv("LAKE_MAINTENANCE_BINARY")
	}
	if binary == "" {
		binary = "lake-compact"
	}
	cmd := exec.CommandContext(ctx, binary,
		"-warehouse", warehouse, "-namespace", "fieldvalue", "-table", table,
		"-operation", operation, "-catalog", lakeTestCatalogEndpoint(), "-kind", "data",
		"-data-layout", "larger-v2")
	cmd.Env = append(os.Environ(),
		"GOMAXPROCS=2",
		"LAKE_MAINTENANCE_S3_ENDPOINT="+lakeTestStorageProfileEndpoint(),
		"LAKE_MAINTENANCE_S3_REGION="+lakeTestRegion(),
	)
	if lakeTestS3Flavor() != "aws" {
		cmd.Env = append(cmd.Env,
			"LAKE_MAINTENANCE_S3_KEY="+lakeTestAccessKey(),
			"LAKE_MAINTENANCE_S3_SECRET="+lakeTestSecretKey(),
		)
	}
	wire, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("field-value compaction: %v: %s", err, wire)
	}
	var result compactResult
	if err = json.Unmarshal(wire, &result); err != nil {
		t.Fatalf("field-value compaction response: %v: %s", err, wire)
	}
	return result
}

// fieldValueTableMetadata is retained for readers that need a pinned snapshot
// in later FV1 arms. Keeping this generic avoids coupling derived tables to the
// authoritative-record table naming helper.
func fieldValueTableMetadata(t *testing.T, warehouse, namespace, table string) lakeTableMetadata {
	t.Helper()
	code, body := management(t, "GET", "/catalog/v1/config?warehouse="+url.QueryEscape(warehouse), nil)
	if code != 200 {
		t.Fatalf("catalog config: %d", code)
	}
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err := json.Unmarshal(body, &cfg); err != nil {
		t.Fatal(err)
	}
	path := "/catalog/v1/" + cfg.Defaults["prefix"] + "/namespaces/" + url.PathEscape(namespace) + "/tables/" + url.PathEscape(table)
	code, body = management(t, "GET", path, nil)
	if code != 200 {
		t.Fatalf("table metadata: %d: %s", code, body)
	}
	var metadata lakeTableMetadata
	if err := json.Unmarshal(body, &metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.Metadata.Format != 2 || metadata.Location == "" || metadata.Metadata.Snapshot == 0 {
		t.Fatalf("unexpected metadata: %+v", metadata)
	}
	return metadata
}
