package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func TestLakeCompatibilityFieldRanges(t *testing.T) {
	for _, width := range []int{512, 2304} {
		t.Run(fmt.Sprint(width), func(t *testing.T) { runSnapshotWideLayout(t, width, false, true) })
	}
}

func TestLakeCompatibilityPartitionResume(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	c.CollectionID = "compatibility-pages"
	createCompatibilityTable(t, warehouse, c)
	var batch []lakerecords.Write
	for i, n := 0, 0; n < 530; i++ {
		id := fmt.Sprintf("id-%05d", i)
		if schemacatalog.RecordPartition(id) != "0" {
			continue
		}
		batch = append(batch, newQueueWrite(t, a, c, id, `{"n":1,"items":[{"id":"a"},{"id":"b"}]}`))
		n++
		if len(batch) == 64 || n == 530 {
			publishQueue(t, a, batch...)
			batch = nil
		}
	}
	partial, finished, turns := false, false, 0
	for ; turns < 32; turns++ {
		// Every turn has a cold reader/repository: the continuation must be durable.
		reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		source, err := lakerecords.NewSchemaSource(reader)
		if err != nil {
			t.Fatal(err)
		}
		repo, err := schemapg.New(db, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		if err = repo.Init(ctx); err != nil {
			t.Fatal(err)
		}
		service, err := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		g, err := service.Refresh(ctx, c)
		if err != nil && !errors.Is(err, schemacatalog.ErrPending) {
			t.Fatal(err)
		}
		var pending int
		if e := db.QueryRow(`SELECT count(*) FROM json_schema.range_units WHERE namespace=$1 AND convert_from(state,'UTF8')::jsonb->>'Done'='false' AND convert_from(state,'UTF8')::jsonb->>'Cursor'<>''`, warehouse).Scan(&pending); e != nil {
			t.Fatal(e)
		}
		partial = partial || pending > 0
		if err == nil {
			if !g.Profile.Complete || g.Profile.RecordsSeen != 530 {
				t.Fatal("incomplete population", g.Profile.RecordsSeen)
			}
			cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if e != nil {
				t.Fatal(e)
			}
			out, e := reader.ExecuteInferred(ctx, cut, repo, lakerecords.QueryPlan{Collection: c.CollectionID, Mode: "count", Output: "left"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
			if e != nil || out.Count != 530 || !out.Complete {
				t.Fatal("exact multipage count", out, e)
			}
			if e = reader.ReleaseCut(ctx, cut); e != nil {
				t.Fatal(e)
			}
			finished = true
		}
		if err = reader.Close(); err != nil {
			t.Fatal(err)
		}
		if finished {
			break
		}
	}
	if !partial || !finished {
		t.Fatal("missing durable partial-page resume", partial, finished)
	}
	assertCompatibilityRanges(t, db, warehouse, 1)
	t.Logf("compatibility multipage records=530 exact_count=530 cold_turns=%d partial_checkpoint=true", turns+1)
}

// Identity partitioning is a real Iceberg layout that the native file adapter
// does not support. Both writes and inference use the ordinary production ports.
func createCompatibilityTable(t *testing.T, warehouse string, c jsonprofile.Collection) {
	t.Helper()
	wire, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	id := sha256.Sum256(wire)
	engine, err := recordOpener(warehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	_, err = engine.ExecContext(context.Background(), `CREATE TABLE lake.generic.c_`+hex.EncodeToString(id[:28])+` (
 tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,
 operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,
 profile_json BLOB,projection_complete BOOLEAN
 ) PARTITIONED BY (collection_id) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`)
	if err != nil {
		t.Fatal(err)
	}
}

func assertCompatibilityRanges(t *testing.T, db *sql.DB, warehouse string, collections int) {
	t.Helper()
	var inventories, digests int
	err := db.QueryRow(`SELECT count(*) FROM json_schema.inventories WHERE namespace=$1`, warehouse).Scan(&inventories)
	if err != nil || inventories != collections {
		t.Fatal("compatibility inventory not used", inventories, err)
	}
	err = db.QueryRow(`SELECT count(*) FROM json_schema.range_units WHERE namespace=$1 AND convert_from(state,'UTF8')::jsonb ? 'Digest'`, warehouse).Scan(&digests)
	if err != nil || digests == 0 {
		t.Fatal("partition membership proofs not persisted", digests, err)
	}
	t.Logf("compatibility_ranges warehouse=%s inventories=%d digest_checkpoints=%d", warehouse, inventories, digests)
}
