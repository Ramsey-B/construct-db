package collectionhost

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Read-only payload diagnostic on the retained capacity estate. It creates and
// releases ordinary read pins, but never seeds records or starts extra workers.
func TestRetainedVisibilityCost(t *testing.T) {
	if os.Getenv("VISIBILITY_COST_TEST") != "1" {
		t.Skip("explicit retained local fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", c.ControlDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := lakerecords.New(c.opener(), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, c.Warehouse)
	if err != nil {
		t.Fatal(err)
	}
	load, err := c.snapshotLoader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{
		Open: c.queryOpener(), ProtectCuts: true, ReuseEngine: true, UsePublishedFieldContracts: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT ON (h.record_id) h.record_id,r.operation_id
FROM lake_admission.receipts r JOIN lake_admission.collections c USING(namespace,scope)
JOIN lake_admission.heads h USING(namespace,scope,record_hash)
WHERE r.namespace=$1 AND c.tenant=$2 AND c.collection='items' AND r.complete AND r.payload_revision>0
ORDER BY h.record_id,r.revision DESC LIMIT 64`, c.Warehouse, c.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	var after []lakerecords.ReadAfter
	for rows.Next() {
		ref := lakerecords.ReadAfter{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: c.Tenant, CollectionID: "items"}}}
		if err = rows.Scan(&ref.Key.RecordID, &ref.OperationID); err != nil {
			t.Fatal(err)
		}
		after = append(after, ref)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(after) != 64 {
		t.Fatal("retained 64 receipts required", err)
	}
	for turn, n := range []int{0, 1, 64, 64, 1, 64, 64, 0} {
		phaseUS := map[string]int64{}
		calls := map[string]int{}
		observed := lakerecords.WithQueryPhaseObserver(ctx, func(e lakerecords.QueryPhaseEvent) {
			if e.End {
				phaseUS[e.Phase] += e.Elapsed.Microseconds()
				calls[e.Phase]++
			}
		})
		observed = lakerecords.WithQueryEngineObserver(observed, func(e lakerecords.QueryEngineEvent) {
			phaseUS["engine_"+e.Phase] += e.Elapsed.Microseconds()
			calls["engine_"+e.Phase]++
		})
		start := time.Now()
		cut, e := r.Capture(observed, c.Tenant, []string{"items"}, after[:n])
		if e != nil {
			t.Fatal(e)
		}
		if e = r.ReleaseCut(ctx, cut); e != nil {
			t.Fatal(e)
		}
		t.Logf("turn=%d receipts=%d elapsed_us=%d phase_us=%v calls=%v", turn, n, time.Since(start).Microseconds(), phaseUS, calls)
	}
}
