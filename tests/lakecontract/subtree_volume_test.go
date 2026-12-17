package lakecontract

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
)

// Fresh equivalent data, not a backfill or a replay of logical user mutations.
// Uses the same deterministic records, independent oracle and admission worker
// as the earlier 2-GiB gate, enabling only the optional physical access path.
func TestLakeSubtreeVolumeSeed(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SUBTREE_VOLUME") != "1" {
		t.Skip("explicit finite compact-volume protocol")
	}
	if capacityFile("cpu.max") != "600000 100000" || capacityFile("memory.max") != "2147483648" || volumeDiskKiB(t) < 12<<20 {
		t.Fatal("frozen resources or initial disk headroom mismatch")
	}
	warehouse, db, _, _, _ := queueFixture(t)
	t.Setenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE", warehouse)
	runBalancedVolumeGrowthPhysical(t, 0, 32768, 6, 12<<20, 30*time.Minute, true, 40000, true)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store.WithSubtreeProjections(), warehouse)
	if err != nil {
		t.Fatal(err)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	g := h.ready("primary", "exhibitions", nil)
	f.generations["exhibitions"] = g
	f.fields["exhibitions"] = map[string]string{}
	for _, field := range h.fields("primary", "exhibitions", g) {
		f.fields["exhibitions"][field.Path] = field.ID
	}
	f.seed("venues", map[string]string{"good": `{"country":"US","code":"hall","accessible":true}`, "duplicate": `{"country":"US","code":"hall","accessible":true}`, "wrong": `{"country":"CA","code":"hall","accessible":false}`})
	f.seed("sponsors", map[string]string{"good": `{"code":"patron","active":true}`, "wrong": `{"code":"inactive","active":false}`})
	f.seed("artifacts", map[string]string{"good": `{"code":"painting","medium":"oil"}`, "wrong": `{"code":"sculpture","medium":"stone"}`})
	def := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "exhibitions", Generation: g.Generation}, Right: schemacatalog.RelationEndpoint{Collection: "venues", Generation: f.generations["venues"].Generation}}
	for _, pair := range [][2]string{{"country", "country"}, {"venue", "code"}} {
		def.Pairs = append(def.Pairs, schemacatalog.RelationPair{Left: f.fields["exhibitions"][fmt.Sprintf("$[%q]", pair[0])], Right: f.fields["venues"][fmt.Sprintf("$[%q]", pair[1])], Type: "string"})
	}
	h.metadata("primary", "PUT", "relationships/venue", schemacatalog.RelationWrite{Definition: def}, 200)
	h.metadata("primary", "POST", "relationships/venue/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	f.relation("sponsor", "exhibitions", "sponsors", `$["sponsor"]`, `$["code"]`, "")
	f.relation("artifact", "exhibitions", "artifacts", `$["artifact"]`, `$["code"]`, "")

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	snap, err := lakeQueryLoader(t, warehouse)(ctx, ingestTable("exhibitions"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := engine.QueryContext(ctx, `SELECT file_path FROM iceberg_metadata(?) WHERE status!='DELETED'`, snap.MetadataLocation)
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for rows.Next() {
		var file string
		if err := rows.Scan(&file); err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	var compressed, projected, original int64
	for _, file := range files {
		var size, derived, raw int64
		if err := engine.QueryRowContext(ctx, `SELECT coalesce(sum(total_compressed_size),0),coalesce(sum(total_compressed_size) FILTER (WHERE starts_with(path_in_schema,'p_')),0),coalesce(sum(total_compressed_size) FILTER (WHERE path_in_schema='raw_bytes'),0) FROM parquet_metadata(?)`, file).Scan(&size, &derived, &raw); err != nil {
			t.Fatal(err)
		}
		compressed += size
		projected += derived
		original += raw
	}
	if compressed < int64(32768)*(32<<10) {
		t.Fatal("physical payload unexpectedly small", compressed)
	}
	t.Logf("subtree_volume_ready warehouse=%s rows=32768 parquet_compressed_column_bytes=%d projected_column_bytes=%d original_column_bytes=%d live_files=%d", warehouse, compressed, projected, original, len(files))
}

func TestLakeSubtreeVolumeCold(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_OBSERVE_ERROR", "1")
	runLayoutCapacityPhysical(t, true, true, 32768, 6, false, true)
}

func TestLakeSubtreeVolumeLoad(t *testing.T) {
	t.Setenv("LAKE_LAYOUT_REQUEST_TIMING", "1")
	runLayoutCapacityPhysical(t, false, false, 32768, 6, true, true)
}
