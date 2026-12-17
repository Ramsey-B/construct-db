package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
)

func TestLakeSchemaObservation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	m := h.write("primary", "observation", "one", `{"value":1}`, false)
	g := h.ready("primary", "observation", []collectionapi.After{{RecordID: "one", OperationID: m.op}})
	h.stop()
	h.stop = nil // no worker reads can contaminate reservation assertions
	pins := func() []string {
		rows, err := db.Query(`SELECT token FROM lake_admission.query_pins WHERE namespace=$1 ORDER BY token`, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	before := pins()
	for i := 0; i < 4; i++ {
		b := h.expect("primary", "observation", "POST", "/schema", map[string]any{}, "", 200)
		var actual collectionapi.Schema
		if json.Unmarshal(b, &actual) != nil || actual.State != "ready" || actual.Source != g.Source || actual.Generation != g.Generation {
			t.Fatal("metadata-only identity mismatch")
		}
	}
	if !reflect.DeepEqual(before, pins()) {
		t.Fatal("metadata-only header created retention work")
	}
	h.ready("primary", "observation", []collectionapi.After{{RecordID: "one", OperationID: m.op}})
	if reflect.DeepEqual(before, pins()) {
		t.Fatal("receipt-bound header bypassed protected visibility")
	}
	h.expect("other", "observation", "POST", "/schema", map[string]any{}, "", 404)
	next := h.write("primary", "observation", "one", `{"value":2}`, false)
	h.expect("primary", "observation", "POST", "/schema", map[string]any{"after": []collectionapi.After{{RecordID: "one", OperationID: next.op}}}, "", 409)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		if _, err := a.Step(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := a.Receipt(ctx, jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "observation"}, RecordID: "one"}, next.op)
		if err != nil {
			t.Fatal(err)
		}
		if r.Complete {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	b := h.expect("primary", "observation", "POST", "/schema", map[string]any{}, "", 200)
	var stale collectionapi.Schema
	if json.Unmarshal(b, &stale) != nil || stale.State != "stale" || stale.Source == g.Source || stale.CatalogSource != g.Source {
		t.Fatal("unprofiled publication was reported ready")
	}
	h.startWorkers()
	fresh := h.ready("primary", "observation", []collectionapi.After{{RecordID: "one", OperationID: next.op}})
	if fresh.Source != stale.Source || fresh.Generation <= g.Generation {
		t.Fatal("freshness recovery changed identity")
	}
}
