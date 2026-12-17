package lakecontract

import (
	"context"
	"encoding/json"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"os"
	"slices"
	"testing"
	"time"
)

// Read-only committed-marker replays; the fixture's final head must not change.
func TestLakeMaintenanceLifecycle(t *testing.T) {
	const warehouse = "preflight_1791646104425029093"
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_HANDOFF_RETAINED") != warehouse {
		t.Skip("explicit retained lifecycle diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(queueControl(t), s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	j, err := a.Maintenance(ctx, c)
	if err != nil || !j.Complete || j.Generation != 12 {
		t.Fatal(j, err)
	}
	var work int64
	command := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(_ lakerecords.MaintenanceJob, b []byte, _ error) {
		var r struct {
			WorkNS   int64
			Replayed bool
		}
		if json.Unmarshal(b, &r) != nil || !r.Replayed {
			t.Error("not a committed replay")
		}
		work = r.WorkNS
	})
	before, err := command.Snapshot(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	var elapsedSamples []int64
	for i := 0; i < 3; i++ {
		began := time.Now()
		got, err := command.Execute(ctx, j)
		elapsed := time.Since(began)
		elapsedSamples = append(elapsedSamples, int64(elapsed))
		if err != nil || got != j.Result {
			t.Fatal(got, err)
		}
		t.Logf("LIFECYCLE_REPLAY reuse=%s sample=%d total_ns=%d work_ns=%d overhead_ns=%d", os.Getenv("LAKE_MAINTENANCE_REUSE"), i, elapsed, work, int64(elapsed)-work)
	}
	slices.Sort(elapsedSamples)
	if os.Getenv("LAKE_MAINTENANCE_REUSE") == "1" && elapsedSamples[1] > 1517201228/2 {
		t.Fatal("retained median lifecycle reduction below frozen 50% gate", elapsedSamples)
	}
	after, err := command.Snapshot(ctx, c)
	if err != nil || after != before {
		t.Fatal("retained head changed", after, err)
	}
}
