package lakerecords

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Exercise the actual field-worker snapshot constructor against the same control
// store as schema/typed jobs. No bucket reader or synthetic scheduling delay is
// required to reproduce one worker invalidating another's checkpoint.
func TestInventoryWorkerIsolation(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("inventory_owners_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	r := &QueryReader{admission: a}
	w := &FieldValueWorker{reader: r}
	cut := func(id int64) QueryCut {
		return QueryCut{reader: r, tenant: c.TenantID, tables: map[string]TableSnapshot{c.CollectionID: {TableUUID: "fixture", SnapshotID: id}}}
	}
	schema := &schemaSnapshot{reader: r, collection: c, cut: cut(31)}
	fields := w.inventorySnapshot(cut(7), c) // older pinned job; IDs are opaque
	typed := &schemaSnapshot{reader: r, collection: c, cut: cut(19), inventoryOwner: projectionInventoryOwner}
	limits := jsonprofile.DefaultLimits()
	sources := []*schemaSnapshot{schema, fields, typed}
	builds := make([]nativeInventoryBuild, len(sources))
	for i, source := range sources {
		var err error
		builds[i], err = source.beginInventory(ctx, limits)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Repeated interleaving must neither discard progress nor multiply heads.
	for turn := 0; turn < 4; turn++ {
		for i, source := range sources {
			var err error
			builds[i], err = source.saveInventory(ctx, builds[i], builds[i].State, nil)
			if err != nil {
				t.Fatalf("worker %d lost checkpoint to another lane: %v", i, err)
			}
			if err = source.pruneInventory(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A recreated field worker resumes its durable progress after schema moves.
	schema.cut = cut(43)
	if _, err := schema.beginInventory(ctx, limits); err != nil {
		t.Fatal(err)
	}
	fields = (&FieldValueWorker{reader: r}).inventorySnapshot(cut(7), c)
	resumed, err := fields.beginInventory(ctx, limits)
	if err != nil || resumed.ID != builds[1].ID || resumed.Revision != builds[1].Revision {
		t.Fatal("field checkpoint restarted", resumed, err)
	}
	if _, err = schema.saveInventory(ctx, builds[0], builds[0].State, nil); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("same-lane stale writer was not fenced", err)
	}
	if err = schema.pruneInventory(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = fields.saveInventory(ctx, resumed, resumed.State, nil); err != nil {
		t.Fatal("cleanup reclaimed another owner", err)
	}
	var heads int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.schema_inventory_heads WHERE namespace=$1`, a.namespace).Scan(&heads); err != nil || heads != 3 {
		t.Fatal("checkpoint head count must be bounded by worker lanes, not snapshots", heads, err)
	}
}
