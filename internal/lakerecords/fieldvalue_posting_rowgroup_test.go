package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/compress"
	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/fieldvalue"
)

func TestPostingSinkCoalescesBoundedArrowBatchesIntoLargerBloomRowGroups(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postings.parquet")
	sink, err := newFieldValueParquetSink(path, fieldValuePostingArrowSchema(), 3, 12, compress.Codecs.Zstd, true, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		err = appendFieldValuePosting(sink, fieldValuePostingRow{
			Scope:   fieldvalue.Scope{Tenant: "tenant", Namespace: "namespace", Collection: "collection"},
			FieldID: "field", RecordID: fmt.Sprintf("record-%02d", i), RecordRevision: 1,
			Type: fieldvalue.TypeString, ValueDigest: fmt.Sprintf("%064x", i), DigestKeyID: "key", Occurrences: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err = sink.finish(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var groups, rows, bloomGroups int64
	err = db.QueryRowContext(context.Background(), `WITH m AS (
 SELECT row_group_id,max(row_group_num_rows)::BIGINT row_count,
        count(*) FILTER(WHERE path_in_schema='value_digest' AND bloom_filter_offset IS NOT NULL AND bloom_filter_length>0)::BIGINT blooms
 FROM parquet_metadata(?) GROUP BY row_group_id
)
SELECT count(*),sum(row_count),count(*) FILTER(WHERE blooms=1) FROM m`, path).Scan(&groups, &rows, &bloomGroups)
	if err != nil {
		t.Fatal(err)
	}
	if groups != 3 || rows != 25 || bloomGroups != groups {
		t.Fatalf("unexpected posting row groups groups=%d rows=%d bloom_groups=%d", groups, rows, bloomGroups)
	}
}

func TestPostingBufferedRowGroupCapacity(t *testing.T) {
	if os.Getenv("CONSTRUCTDB_POSTING_ROWGROUP_QUALIFY") != "1" {
		t.Skip("explicit posting row-group capacity qualification")
	}
	const sinks = 32
	root := t.TempDir()
	spools := make([]*fieldValuePostingSpool, sinks)
	for bucket := range spools {
		var err error
		spools[bucket], err = newFieldValuePostingSpool(root, int32(bucket))
		if err != nil {
			t.Fatal(err)
		}
	}
	started := time.Now()
	var peakAlloc uint64
	for row := 0; row < fieldValuePostingRowGroupRows; row++ {
		for bucket, spool := range spools {
			n := row*sinks + bucket
			err := spool.append(fieldValuePostingRow{
				Scope:   fieldvalue.Scope{Tenant: "tenant", Namespace: "namespace", Collection: "collection"},
				FieldID: fmt.Sprintf("field-%02d", bucket%8), RecordID: fmt.Sprintf("record-%010d", n), RecordRevision: 1,
				Type: fieldvalue.TypeString, ValueDigest: fmt.Sprintf("%064x", n), DigestKeyID: "key", Occurrences: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if row%4096 == 0 {
			var memory runtime.MemStats
			runtime.ReadMemStats(&memory)
			peakAlloc = max(peakAlloc, memory.Alloc)
		}
	}
	var outputBytes int64
	for bucket, spool := range spools {
		if err := spool.closeWriter(); err != nil {
			t.Fatal(err)
		}
		writer, err := newFieldValueParquetSink(filepath.Join(root, fmt.Sprintf("posting-%02d.parquet", bucket)),
			fieldValuePostingArrowSchema(), 8192, fieldValuePostingRowGroupRows, compress.Codecs.Zstd, true, true)
		if err != nil {
			t.Fatal(err)
		}
		if err = spool.replay(context.Background(), writer,
			fieldvalue.Scope{Tenant: "tenant", Namespace: "namespace", Collection: "collection"}, "key"); err != nil {
			t.Fatal(err)
		}
		file, err := writer.finish()
		if err != nil {
			t.Fatal(err)
		}
		outputBytes += file.FileBytes
		if err = spool.remove(); err != nil {
			t.Fatal(err)
		}
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		peakAlloc = max(peakAlloc, memory.Alloc)
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	peakAlloc = max(peakAlloc, memory.Alloc)
	t.Logf("POSTING_ROWGROUP_CAPACITY_RESULT layout=spool_then_sequential sinks=%d rows=%d row_group_rows=%d peak_go_alloc_bytes=%d output_bytes=%d elapsed_ms=%d exact=true",
		sinks, sinks*fieldValuePostingRowGroupRows, fieldValuePostingRowGroupRows, peakAlloc, outputBytes, time.Since(started).Milliseconds())
}
