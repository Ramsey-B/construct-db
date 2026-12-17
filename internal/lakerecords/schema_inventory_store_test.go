package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Metadata protocol test, separate from actual Iceberg fixture qualification.
func TestSchemaInventoryDurability(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, e := sql.Open("pgx", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if _, e = db.ExecContext(ctx, schemaInventoryDDL); e != nil {
		t.Fatal(e)
	}
	namespace := fmt.Sprintf("inventory-guards-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "test", CollectionID: "inventory"}
	_, e = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scopeKey(c), c.TenantID, c.CollectionID)
	if e != nil {
		t.Fatal(e)
	}
	makeSnap := func(snapshot int64) *schemaSnapshot {
		r := &QueryReader{admission: &Admission{control: db, namespace: namespace}}
		return &schemaSnapshot{reader: r, collection: c, cut: QueryCut{reader: r, tenant: c.TenantID, tables: map[string]TableSnapshot{c.CollectionID: {TableUUID: "fixture", SnapshotID: snapshot}}}}
	}
	s := makeSnap(1)
	limits := jsonprofile.DefaultLimits()
	b, e := s.beginInventory(ctx, limits)
	if e != nil {
		t.Fatal(e)
	}
	stale := b
	const count = 4097
	for start := 0; start < count; start += 128 {
		st := b.State
		st.Phase = "units"
		var puts []nativeInventoryRow
		for n := start; n < min(start+128, count); n++ {
			u := schemacatalog.SourceUnit{ID: fmt.Sprintf("%064x", n+1), Version: hashString(fmt.Sprint(n)), MaxRecords: 1}
			st.Prefix, e = schemacatalog.ExtendUnitPrefix(st.Prefix, st.LastID, u)
			if e != nil {
				t.Fatal(e)
			}
			st.Count++
			st.LastID = u.ID
			r, e := inventoryRow("unit", u.ID, "", schemaFile{Unit: u})
			if e != nil {
				t.Fatal(e)
			}
			r.Ordinal = st.Count
			r.Prefix = st.Prefix
			puts = append(puts, r)
		}
		b, e = s.saveInventory(ctx, b, st, puts)
		if e != nil {
			t.Fatal(e)
		}
		// New source object reloads durable progress after every bounded commit.
		s = makeSnap(1)
		resumed, e := s.beginInventory(ctx, limits)
		if e != nil || resumed.ID != b.ID || resumed.Revision != b.Revision || resumed.State.Prefix != b.State.Prefix || resumed.State.Count != b.State.Count {
			t.Fatal("restart changed inventory", e)
		}
		b = resumed
	}
	if _, e = s.saveInventory(ctx, stale, stale.State, nil); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("stale checkpoint accepted", e)
	}
	st := b.State
	st.Phase = "ready"
	b, e = s.saveInventory(ctx, b, st, nil)
	if e != nil {
		t.Fatal(e)
	}
	i := &nativeUnitInventory{snap: s, build: b}
	prefix := schemacatalog.InitialUnitPrefix()
	for n := 0; n < count; n++ {
		u, e := i.Unit(ctx, n)
		if e != nil || u.ID != fmt.Sprintf("%064x", n+1) {
			t.Fatal("coverage", n, e)
		}
		wire, _ := json.Marshal(u)
		prefix = hashString(prefix + string(wire))
		p, e := i.Prefix(ctx, n+1)
		if e != nil || p != prefix {
			t.Fatal("prefix", n, e)
		}
	}
	if prefix != i.Digest() {
		t.Fatal("incomplete root")
	}
	// Only the selected synthetic row is damaged, then restored exactly.
	var value []byte
	if e = db.QueryRowContext(ctx, `SELECT value FROM lake_admission.schema_inventory_rows WHERE build=$1 AND ordinal=1`, b.ID).Scan(&value); e != nil {
		t.Fatal(e)
	}
	if _, e = db.ExecContext(ctx, `UPDATE lake_admission.schema_inventory_rows SET value='{}' WHERE build=$1 AND ordinal=1`, b.ID); e != nil {
		t.Fatal(e)
	}
	if _, e = i.Unit(ctx, 0); !errors.Is(e, ErrEvidence) {
		t.Fatal("corrupt row accepted", e)
	}
	if _, e = db.ExecContext(ctx, `UPDATE lake_admission.schema_inventory_rows SET value=$2 WHERE build=$1 AND ordinal=1`, b.ID, value); e != nil {
		t.Fatal(e)
	}
	old := b
	s = makeSnap(2)
	b, e = s.beginInventory(ctx, limits)
	if e != nil || b.ID == old.ID || b.State.Count != 0 {
		t.Fatal("snapshot not isolated", e)
	}
	if _, e = s.saveInventory(ctx, old, old.State, nil); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("superseded worker accepted", e)
	}
	if e = s.pruneInventory(ctx); e != nil {
		t.Fatal(e)
	}
	var remaining int
	if e = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_inventory_rows WHERE build=$1`, old.ID).Scan(&remaining); e != nil || remaining != count-128 {
		t.Fatal("cleanup not bounded", remaining, e)
	}
	old = b
	limits.Fields++
	b, e = s.beginInventory(ctx, limits)
	if e != nil || b.ID == old.ID {
		t.Fatal("limits not isolated", e)
	}
	if _, e = db.ExecContext(ctx, `UPDATE lake_admission.schema_inventories SET checksum=repeat('0',64) WHERE id=$1`, b.ID); e != nil {
		t.Fatal(e)
	}
	rebuilt, e := s.beginInventory(ctx, limits)
	if e != nil || rebuilt.ID == b.ID || rebuilt.State.Count != 0 || rebuilt.State.Phase != "metadata" {
		t.Fatal("corrupt checkpoint not reset to unready discovery", e)
	}
	for _, phase := range []string{"entries", "deletes", "units"} {
		probe := rebuilt
		probe.State.Phase = phase
		probe.State.Manifests = 1
		probe.State.Deletes = 1
		probe.State.Files = 1
		if _, _, e = s.advanceInventory(ctx, nil, TableSnapshot{}, probe, nil); !errors.Is(e, ErrEvidence) {
			t.Fatal("missing rows accepted as EOF", phase, e)
		}
	}
	// A delete-link lost AFTER sealing must not make UnitPage read deleted rows.
	snap := s.cut.tables[c.CollectionID]
	snap.MetadataLocation = "s3://fixture/table/metadata/m.json"
	s.cut.tables[c.CollectionID] = snap
	f := schemaFile{Path: "s3://fixture/table/data/f.parquet", Records: 1, Partition: "{}", Sequence: 1}
	deleteWire, _ := json.Marshal("s3://fixture/table/data/d.parquet")
	f.Unit = schemacatalog.SourceUnit{ID: hashString(f.Path), Version: hashString(nativeUnitSeed(snap, f) + string(deleteWire)), MaxRecords: 1}
	r, _ := inventoryRow("unit", f.Unit.ID, "", f)
	r.Ordinal = 1
	r.Prefix, _ = schemacatalog.ExtendUnitPrefix(schemacatalog.InitialUnitPrefix(), "", f.Unit)
	st = rebuilt.State
	st.Phase = "ready"
	st.Count = 1
	st.Prefix = r.Prefix
	broken, e := s.saveInventory(ctx, rebuilt, st, []nativeInventoryRow{r})
	if e != nil {
		t.Fatal(e)
	}
	s.inventory = &nativeUnitInventory{snap: s, build: broken}
	if _, e = s.UnitPage(ctx, f.Unit, "", 1); !errors.Is(e, ErrEvidence) {
		t.Fatal("lost delete link reached raw read", e)
	}
	reset, e := s.beginInventory(ctx, limits)
	if e != nil || reset.ID == broken.ID || reset.State.Phase != "metadata" {
		t.Fatal("damaged inventory not detached", e)
	}
	// Actual unit-phase batching commits ordered prefixes atomically and resumes
	// from a fresh source object; it does not depend on uncommitted unit rows.
	var entries []nativeInventoryRow
	for n := 0; n < 20; n++ {
		file := schemaFile{Path: fmt.Sprintf("s3://fixture/table/data/f%d.parquet", n), Records: 1, Partition: "{}", Sequence: 1}
		entry, err := inventoryRow("entry", hashString(file.Path), "file", inventoryFile{File: file, Kind: "file"})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, entry)
	}
	st = reset.State
	st.Phase = "entries"
	reset, e = s.saveInventory(ctx, reset, st, nil)
	if e != nil {
		t.Fatal(e)
	}
	// Duplicate live paths in one batched checkpoint must roll back both its
	// cursor and all rows, just as they did across individual manifest commits.
	if _, err := s.saveInventory(ctx, reset, reset.State, []nativeInventoryRow{entries[0], entries[0]}); err == nil {
		t.Fatal("duplicate entry accepted")
	}
	check, err := s.beginInventory(ctx, limits)
	if err != nil || check.Revision != reset.Revision {
		t.Fatal("failed batch advanced cursor", err)
	}
	if rows, err := s.inventoryRows(ctx, reset, "entry", "", "", 128); err != nil || len(rows) != 0 {
		t.Fatal("failed batch retained rows", err)
	}
	for reset.State.Phase == "entries" {
		st, puts, _, err := inventoryStepBatch(reset, 16, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
			st := b.State
			if st.Files == int64(len(entries)) {
				st.Phase = "units"
				return st, nil, nil
			}
			entry := entries[st.Files]
			st.Files++
			st.ManifestsDone++
			return st, []nativeInventoryRow{entry}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		reset, e = s.saveInventory(ctx, reset, st, puts)
		if e != nil {
			t.Fatal(e)
		}
		s = makeSnap(2)
		reset, e = s.beginInventory(ctx, limits)
		if e != nil || reset.State.Files != st.Files || reset.State.Phase != st.Phase {
			t.Fatal("entry batch restart lost progress", e)
		}
	}
	beforeBatch := reset
	for pass, budget := range []int{8, 16} {
		st, puts, steps, err := inventoryStepBatch(reset, budget, func(b nativeInventoryBuild) (nativeInventoryState, []nativeInventoryRow, error) {
			return s.advanceInventory(ctx, nil, snap, b, nil)
		})
		if err != nil || steps > budget || (pass == 0 && (st.Count != 8 || len(puts) != 8)) || (pass == 1 && (st.Count != 20 || st.Phase != "ready" || len(puts) != 12)) {
			t.Fatal("bounded unit batch", pass, st, steps, err)
		}
		reset, e = s.saveInventory(ctx, reset, st, puts)
		if e != nil {
			t.Fatal(e)
		}
		s = makeSnap(2)
		reset, e = s.beginInventory(ctx, limits)
		if e != nil || reset.State.Count != st.Count || reset.State.Prefix != st.Prefix {
			t.Fatal("batched restart lost prefix", e)
		}
	}
	if _, e = s.saveInventory(ctx, beforeBatch, beforeBatch.State, nil); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("stale batched revision accepted", e)
	}
	i = &nativeUnitInventory{snap: s, build: reset}
	prefix = schemacatalog.InitialUnitPrefix()
	last := ""
	for n := 0; n < 20; n++ {
		u, err := i.Unit(ctx, n)
		if err != nil || u.ID <= last {
			t.Fatal("batch unit order", n, err)
		}
		wire, _ := json.Marshal(u)
		prefix = hashString(prefix + string(wire))
		actual, err := i.Prefix(ctx, n+1)
		if err != nil || actual != prefix {
			t.Fatal("batch prefix", n, err)
		}
		last = u.ID
	}
	t.Logf("4097 ordered units/prefixes; restart every page; stale/superseded CAS, snapshot/limits isolation, corrupt rows/checkpoints, 128-row orphan cleanup pass; namespace=%s", namespace)
}
