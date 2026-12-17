package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeSchemaMetadataCache(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"n":1}`))
	publishQueue(t, a, newQueueWrite(t, a, c, "b", `{"n":2}`))
	publishQueue(t, a, newQueueWrite(t, a, c, "a", `{"n":3}`))
	meter := newSchemaBucketMeter(t)
	store, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(meter.server.URL, "http://")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	load := func() string {
		t.Helper()
		admission, e := lakerecords.NewAdmission(db, store, warehouse)
		if e != nil {
			t.Fatal(e)
		}
		reader := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
		defer reader.Close()
		source, e := lakerecords.NewSchemaSource(reader)
		if e != nil {
			t.Fatal(e)
		}
		snap, e := source.Open(ctx, c)
		if e != nil {
			t.Fatal(e)
		}
		defer snap.Close()
		units, ok, e := snap.(schemacatalog.UnitSnapshot).Units(ctx)
		if e != nil || !ok || len(units) == 0 {
			t.Fatal("native discovery", units, ok, e)
		}
		b, _ := json.Marshal(units)
		return string(b)
	}
	total := func(m map[string]int64) int64 {
		var n int64
		for _, v := range m {
			n += v
		}
		return n
	}
	want := load()
	cold := meter.snapshot()
	meter.reset()
	if got := load(); got != want {
		t.Fatal("restart changed native contributions")
	}
	warm := meter.snapshot()
	var objects int
	for path, n := range cold {
		// All delete files are cached in discovery; raw unit pages are not part
		// of this measurement. Exactly two fresh metadata objects remain: the
		// current JSON metadata and its manifest list.
		if warm[path] == 0 && n > 0 {
			objects++
		}
		if strings.HasSuffix(path, ".parquet") && warm[path] != 0 {
			t.Fatal("cached delete rediscovered", path)
		}
	}
	if objects < 3 || total(warm) >= total(cold) {
		t.Fatal("no measurable metadata reuse", cold, warm)
	}
	t.Logf("metadata discovery cold_bytes=%d cached_bytes=%d avoided_objects=%d warehouse=%s", total(cold), total(warm), objects, warehouse)

	// A damaged cached entry is a miss, not partial schema authority. Select
	// only this synthetic fixture's first entry, leaving raw/catalog data intact.
	var key, scope string
	if err = db.QueryRowContext(ctx, `SELECT cache_key,scope FROM lake_admission.schema_metadata_cache WHERE namespace=$1 ORDER BY sequence LIMIT 1`, warehouse).Scan(&key, &scope); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.schema_metadata_cache SET checksum=repeat('0',64) WHERE namespace=$1 AND scope=$2 AND cache_key=$3`, warehouse, scope, key); err != nil {
		t.Fatal(err)
	}
	meter.reset()
	if load() != want || total(meter.snapshot()) <= total(warm) {
		t.Fatal("damaged cache did not reconstruct exact descriptors")
	}
	var bad int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_metadata_cache WHERE namespace=$1 AND checksum=repeat('0',64)`, warehouse).Scan(&bad); err != nil || bad != 0 {
		t.Fatal("damaged entry not repaired", bad, err)
	}

	// Removing only disposable cache rows gives a same-cut counterfactual;
	// native membership and versioned contributions must remain identical.
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.schema_metadata_cache WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	meter.reset()
	if load() != want || total(meter.snapshot()) != total(cold) {
		t.Fatal("empty-cache recovery differs", cold, meter.snapshot())
	}

	// Fill the fixed cache with unrelated old descriptors. Real discovery must
	// evict them automatically, stay bounded, and preserve exact contributions.
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.schema_metadata_cache WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.schema_metadata_cache(namespace,scope,cache_key,payload,checksum)
SELECT $1,$2,repeat('0',32)||md5(i::text),convert_to('[]','UTF8'),repeat('0',64) FROM generate_series(1,4096) i`, warehouse, scope); err != nil {
		t.Fatal(err)
	}
	if load() != want {
		t.Fatal("cache eviction changed native contributions")
	}
	var count int
	var bytes int64
	if err = db.QueryRowContext(ctx, `SELECT count(*),sum(octet_length(payload)) FROM lake_admission.schema_metadata_cache WHERE namespace=$1`, warehouse).Scan(&count, &bytes); err != nil || count != 4096 || bytes > 8<<20 {
		t.Fatal("cache exceeded fixed budget", count, bytes, err)
	}
	t.Logf("metadata cache recovery/corruption/eviction exact; entries=%d bytes=%d", count, bytes)
}
