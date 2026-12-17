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
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Explicit finite source-volume regression. The seed uses the native Iceberg
// writer, not hand-published metadata or synthetic references to absent payloads.
func TestLakeNativeInventoryBeyond4096(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_NATIVE_INVENTORY_VOLUME") != "1" {
		t.Skip("explicit finite native inventory volume fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	warehouse, control, store, admission, c := queueFixture(t)
	c.CollectionID = "paged-native-volume"
	idwire, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(idwire)
	table := "lake.generic.c_" + hex.EncodeToString(digest[:28])
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	_, err = engine.ExecContext(ctx, `CREATE TABLE `+table+` (tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,profile_json BLOB,projection_complete BOOLEAN) PARTITIONED BY (bucket(16384,record_id)) WITH ('format-version'='2','write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`)
	if err != nil {
		t.Fatal(err)
	}
	// Ordinary admission enrolls this collection; fixture bulk setup deliberately
	// bypasses the HTTP/write-throughput path, and is not its qualification.
	publishQueue(t, admission, newQueueWrite(t, admission, c, "seed", `{"n":0}`))
	if _, err = engine.ExecContext(ctx, `CREATE TEMP TABLE fixture_seed (id VARCHAR,raw BLOB,profile BLOB)`); err != nil {
		t.Fatal(err)
	}
	stmt, err := engine.PrepareContext(ctx, `INSERT INTO fixture_seed VALUES(?,?,?)`)
	if err != nil {
		t.Fatal(err)
	}
	const records = 6000
	for n := 1; n <= records; n++ {
		id := fmt.Sprintf("r%05d", n)
		raw := []byte(fmt.Sprintf(`{"n":%d,"items":[{"v":"yes","n":%d},{"v":"no","n":-1}]}`, n, n))
		p, e := jsonprofile.New(jsonprofile.Source{Collection: c, Slice: id, Snapshot: "1"}, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		if e = p.Observe(raw); e != nil {
			t.Fatal(e)
		}
		profile, _ := json.Marshal(p.SummaryWithExamples())
		if _, e = stmt.ExecContext(ctx, id, raw, profile); e != nil {
			t.Fatal(e)
		}
	}
	stmt.Close()
	started := time.Now()
	for start := 0; start < records; start += 128 {
		_, err = engine.ExecContext(ctx, `INSERT INTO `+table+` SELECT ?,?,id,1,'volume-fixture',false,raw,sha256(raw),profile,false FROM fixture_seed WHERE id>? AND id<=?`, c.TenantID, c.CollectionID, fmt.Sprintf("r%05d", start), fmt.Sprintf("r%05d", min(start+128, records)))
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("native bucket seed records=%d elapsed=%s warehouse=%s", records+1, time.Since(started), warehouse)
	repo, err := schemapg.New(control, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	reader := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	defer func() { reader.Close() }()
	source, err := lakerecords.NewSchemaSource(reader)
	if err != nil {
		t.Fatal(err)
	}
	var inventory schemacatalog.UnitInventory
	var snap schemacatalog.Snapshot
	started = time.Now()
	turns := 0
	for ; turns < 1024; turns++ {
		if turns == 2 {
			reader.Close()
			reader = lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
			source, _ = lakerecords.NewSchemaSource(reader)
		}
		snap, err = source.Open(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		var supported bool
		inventory, supported, err = snap.(schemacatalog.PagedUnitSnapshot).PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), nil)
		if !supported {
			t.Fatal("native layout unexpectedly fell back", err)
		}
		if errors.Is(err, schemacatalog.ErrPending) {
			snap.Close()
			if _, e := repo.Header(ctx, c); !errors.Is(e, schemacatalog.ErrNotFound) {
				t.Fatal("partial inventory became schema authority", e)
			}
			continue
		}
		if err != nil {
			snap.Close()
			t.Fatal(err)
		}
		break
	}
	if inventory == nil || inventory.Count() <= 4096 {
		t.Fatal("did not cross native unit ceiling", turns)
	}
	prefix := schemacatalog.InitialUnitPrefix()
	last := ""
	for n := 0; n < inventory.Count(); n++ {
		u, e := inventory.Unit(ctx, n)
		if e != nil || u.ID <= last || u.MaxRecords < 1 {
			t.Fatal("ordered unit coverage", n, e)
		}
		wire, _ := json.Marshal(u)
		h := sha256.Sum256([]byte(prefix + string(wire)))
		prefix = hex.EncodeToString(h[:])
		last = u.ID
		got, e := inventory.Prefix(ctx, n+1)
		if e != nil || got != prefix {
			t.Fatal("prefix coverage", n, e)
		}
	}
	if prefix != inventory.Digest() {
		t.Fatal("root differs")
	}
	snap.Close()
	t.Logf("native inventory units=%d turns=%d elapsed=%s restart=true", inventory.Count(), turns+1, time.Since(started))
	finish := func() schemacatalog.Generation {
		t.Helper()
		service, e := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		for turn := 0; turn < 4096; turn++ {
			g, e := service.Refresh(ctx, c)
			if errors.Is(e, schemacatalog.ErrPending) {
				if turn%250 == 0 {
					t.Logf("range progress turn=%d", turn)
				}
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			t.Logf("range completed turns=%d records=%d", turn+1, g.Profile.RecordsSeen)
			return g
		}
		t.Fatal("range did not finish")
		return schemacatalog.Generation{}
	}
	started = time.Now()
	g := finish()
	if g.Profile.RecordsSeen != records+1 {
		t.Fatal("schema population", g.Profile.RecordsSeen)
	}
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	out, e := reader.ExecuteInferred(ctx, cut, repo, lakerecords.QueryPlan{Collection: c.CollectionID, Mode: "count", Output: "left"}, lakerecords.QueryLimits{Rows: 10, Bytes: 1 << 20})
	reader.ReleaseCut(ctx, cut)
	if e != nil || out.Count != records+1 {
		t.Fatal("exact count", out.Count, e)
	}
	t.Logf("native >4096 inference/count exact elapsed=%s", time.Since(started))
	// A real replacement and delete change unit versions/membership. The current
	// schema must rebuild/reuse only current contributions, never keep deleted rows.
	_, err = store.ApplyBatch(ctx, []lakerecords.Mutation{
		{Key: jsonprofile.RecordKey{Collection: c, RecordID: "r00001"}, OperationID: "volume-replace", ExpectedRevision: 1, Raw: []byte(`{"n":9001,"replacement":true}`)},
		{Key: jsonprofile.RecordKey{Collection: c, RecordID: "r00002"}, OperationID: "volume-delete", ExpectedRevision: 1, Delete: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	repo, _ = schemapg.New(control, warehouse)
	g = finish()
	if g.Profile.RecordsSeen != records {
		t.Fatal("replacement/delete population", g.Profile.RecordsSeen)
	}
	var stateBytes int
	if e = control.QueryRowContext(ctx, `SELECT max(octet_length(state)) FROM lake_admission.schema_inventories WHERE namespace=$1`, warehouse).Scan(&stateBytes); e != nil || stateBytes > 65536 {
		t.Fatal("state bound", stateBytes, e)
	}
	t.Logf("native replacement/delete/repository restart exact; state_bytes=%d retained=%s", stateBytes, warehouse)
}

// Read-only final-code checks on the retained, already mutated volume fixture;
// no new seed or repeated load trial.
func TestLakeNativeInventoryRetainedResults(t *testing.T) {
	warehouse := os.Getenv("LAKE_NATIVE_INVENTORY_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || !strings.HasPrefix(warehouse, "preflight_") {
		t.Skip("explicit retained synthetic volume fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := queueControl(t)
	var engine *sql.DB
	opener := func(ctx context.Context) (*sql.DB, error) {
		var err error
		engine, err = recordOpener(warehouse)(ctx)
		return engine, err
	}
	store, e := lakerecords.New(opener, "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, store, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	repo, e := schemapg.New(db, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if e = repo.Init(ctx); e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "paged-native-volume"}
	g, e := repo.Load(ctx, c)
	if e != nil {
		t.Fatal(e)
	}
	fields := map[string]string{}
	for _, f := range g.Profile.Fields {
		fields[f.Path] = f.ID
	}
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	defer r.Close()
	cut, e := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer r.ReleaseCut(ctx, cut)
	exec := func(name string, p lakerecords.QueryPlan, want int64, sum, raw string) bool {
		t.Helper()
		return t.Run(name, func(t *testing.T) {
			started := time.Now()
			out, e := r.ExecuteInferred(ctx, cut, repo, p, lakerecords.QueryLimits{Rows: 10, Bytes: 8192})
			if e != nil || !out.Complete || out.Count != want {
				t.Fatal(name, out, e)
			}
			if sum != "" && (out.Sum == nil || *out.Sum != sum) {
				t.Fatal(name, "wrong exact sum", out.Sum)
			}
			if raw != "" && (len(out.Records) != 1 || out.Records[0].Raw != raw) {
				t.Fatal(name, "original bytes differ")
			}
			t.Logf("retained_volume case=%s count=%d exact=true elapsed=%s", name, out.Count, time.Since(started))
			if os.Getenv("LAKE_NATIVE_QUERY_DIAGNOSTIC") == "1" {
				var memory string
				if err := engine.QueryRowContext(ctx, `SELECT coalesce(string_agg(tag||':'||memory_usage_bytes::VARCHAR,',' ORDER BY tag),'') FROM duckdb_memory() WHERE memory_usage_bytes>0`).Scan(&memory); err != nil {
					t.Fatal(err)
				}
				t.Logf("retained engine memory bytes=%s", memory)
			}
		})
	}
	p := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}
	exec("current-count", p, 6000, "", "")
	p.Mode = "sum"
	p.SumField = fields[`$["n"]`]
	sumPassed := exec("current-exact-sum", p, 6000, "18011998", "")
	if !sumPassed && os.Getenv("LAKE_NATIVE_QUERY_DIAGNOSTIC") == "1" {
		// A failed execution discards its engine. This second sum distinguishes a
		// per-query failure from memory retained by the preceding successful count.
		exec("sum-after-engine-reset", p, 6000, "18011998", "")
	}
	p.Mode = "count"
	p.SumField = ""
	p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", fields[`$["items"][]["v"]`], `"yes"`), lakeEq("left", fields[`$["items"][]["n"]`], `-1`)}
	exec("same-member-decoy", p, 0, "", "")
	p.Mode = "records"
	p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", fields[`$["replacement"]`], `true`)}
	exec("replacement-raw", p, 1, "", `{"n":9001,"replacement":true}`)
}

func TestLakeNativeInventoryRetainedDiscovery(t *testing.T) {
	warehouse := os.Getenv("LAKE_NATIVE_INVENTORY_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || !strings.HasPrefix(warehouse, "preflight_") {
		t.Skip("explicit retained volume inventory")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db := queueControl(t)
	store, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, store, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	if e = a.Init(ctx); e != nil {
		t.Fatal(e)
	}
	r := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	defer r.Close()
	source, e := lakerecords.NewSchemaSource(r)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "paged-native-volume"}
	for turn := 0; turn < 1024; turn++ {
		snap, e := source.Open(ctx, c)
		if e != nil {
			t.Fatal(e)
		}
		inv, supported, e := snap.(schemacatalog.PagedUnitSnapshot).PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), nil)
		snap.Close()
		if !supported {
			t.Fatal("unsupported retained layout", e)
		}
		if errors.Is(e, schemacatalog.ErrPending) {
			continue
		}
		if e != nil {
			t.Fatal(e)
		}
		if inv.Count() <= 4096 {
			t.Fatal("lost inventory", inv.Count())
		}
		t.Logf("final counter-bound inventory units=%d turns=%d retained=%s", inv.Count(), turn+1, warehouse)
		return
	}
	t.Fatal("retained discovery failed to finish")
}

// Diagnostic only: direct SQL is not a product-query or coverage qualification.
func TestLakeNativeInventoryPayloadCost(t *testing.T) {
	warehouse := os.Getenv("LAKE_NATIVE_INVENTORY_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_NATIVE_QUERY_DIAGNOSTIC") != "1" || !strings.HasPrefix(warehouse, "preflight_") {
		t.Skip("explicit retained payload diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	wire, _ := json.Marshal([]string{"queue-tenant", "paged-native-volume"})
	digest := sha256.Sum256(wire)
	table := "lake.generic.c_" + hex.EncodeToString(digest[:28])
	var count, rawBytes, profileBytes int64
	var sum string
	err = db.QueryRowContext(ctx, `SELECT count(*),sum(octet_length(raw_bytes)),sum(octet_length(profile_json)),sum(TRY_CAST(json_extract(decode(raw_bytes),'/n') AS HUGEINT))::VARCHAR FROM `+table+` WHERE NOT deleted`).Scan(&count, &rawBytes, &profileBytes, &sum)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("payload diagnosis rows=%d raw_bytes=%d profile_bytes=%d direct_sum=%s", count, rawBytes, profileBytes, sum)
}
