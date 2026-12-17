package lakecontract

import (
	"context"
	"encoding/json"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"os"
	"testing"
	"time"
)

// One explicitly gated repair after safety qualification. Never runs publishers
// or drains the original 57 queued writes; the original job/base is immutable.
func TestLakeDeleteRetainedRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_DELETE_REPAIR") != "1" {
		t.Skip("explicit same-job retained recovery")
	}
	const warehouse = "preflight_1791647511880522392"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db := queueControl(t)
	s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	j, e := a.Maintenance(ctx, c)
	if e != nil || j.Complete || j.Generation != 7 || j.Base.Snapshot != 2359041778764893304 {
		t.Fatal("retained job changed", j, e)
	}
	before := batchState(t, warehouse)
	if before.snapshot != j.Base.Snapshot {
		t.Fatal("base changed")
	}
	held := compactRows(t, warehouse, before)
	reader := lakeQueryReader(t, a, warehouse)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: workloadCatalog(c.TenantID).Collections["devices"]}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
	shapes := func() []lakerecords.QueryResult {
		cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if e != nil {
			t.Fatal(e)
		}
		var results []lakerecords.QueryResult
		for i := 0; i < 6; i++ {
			p, _ := workloadPlan(i)
			if p.Relation != "" {
				p.Relation = "self"
			} else {
				p.Collection = c.CollectionID
			}
			got, e := reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
			if e != nil {
				t.Fatal(e)
			}
			results = append(results, got)
		}
		return results
	}
	prior := shapes()
	var measured compactResult
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(_ lakerecords.MaintenanceJob, b []byte, _ error) {
		if json.Unmarshal(b, &measured) != nil {
			t.Error("missing recovery IO")
		}
	})
	if found, e := a.MaintenanceStep(ctx, cmd); !found || e != nil {
		t.Fatal("retained recovery", found, e)
	}
	after := batchState(t, warehouse)
	if after.snapshots != before.snapshots+1 || after.snapshot == before.snapshot {
		t.Fatal("not one commit")
	}
	if measured.RemovedDeleteFiles != 64 || measured.AddedDeleteFiles != 1 || measured.RemovedDataFiles != 0 || measured.AddedDataFiles != 0 {
		t.Fatal("wrong bounded rewrite", measured)
	}
	assertCompactRows(t, warehouse, before, held)
	assertCompactRows(t, warehouse, after, held)
	for i, got := range shapes() {
		if !trafficAnswerMatches(got, prior[i]) {
			t.Fatal("retained shape changed", i)
		}
	}
	completed, e := a.Maintenance(ctx, c)
	if e != nil || !completed.Complete || completed.Generation != j.Generation || completed.Base != j.Base || completed.Result.Snapshot != after.snapshot {
		t.Fatal(completed, e)
	}
	var complete, pending int
	if e = db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE complete),count(*) FILTER(WHERE NOT complete) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&complete, &pending); e != nil || complete != 546 || pending != 57 {
		t.Fatal("queue drained/changed", complete, pending, e)
	}
	wire, _ := json.Marshal(map[string]any{"warehouse": warehouse, "job": completed, "result": measured, "complete_receipts": complete, "pending_receipts": pending, "same_rows_and_six_shapes": true})
	t.Logf("DELETE_RETAINED_RECOVERY %s", wire)
}
