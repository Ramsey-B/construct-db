package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// One explicitly selected, read-only diagnostic; never repairs or drains a fixture.
func TestLakeMaintenanceHandoffRetained(t *testing.T) {
	warehouse := os.Getenv("LAKE_HANDOFF_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse != "preflight_1791646104425029093" {
		t.Skip("frozen retained traffic diagnostic only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := queueControl(t)
	var complete, pending int
	if e := db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE complete),count(*) FILTER(WHERE NOT complete) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&complete, &pending); e != nil || complete != 828 || pending != 0 {
		t.Fatal("fixture changed", complete, pending, e)
	}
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
	if e != nil || !j.Complete || j.Generation != 12 {
		t.Fatal("maintenance not complete", j, e)
	}
	var ids [][]string
	if e = json.Unmarshal(scopedIDsJSON, &ids); e != nil {
		t.Fatal(e)
	}
	state := &workloadState{history: map[jsonprofile.RecordKey]map[int64]workloadVersion{}, minimum: map[jsonprofile.RecordKey]int64{}}
	for bucket, names := range ids {
		for i, id := range names {
			key := jsonprofile.RecordKey{Collection: c, RecordID: id}
			v := workloadVersion{raw: workloadRaw(i, 0)}
			rev := int64(1)
			if bucket == 0 && i%16 == 0 {
				rev = 2
				v.raw = workloadRaw(i, 1)
				if i == 0 {
					v = workloadVersion{deleted: true}
				}
			}
			state.history[key] = map[int64]workloadVersion{rev: v}
			state.minimum[key] = rev
		}
	}
	for i := 0; i < 600; i++ {
		key := jsonprofile.RecordKey{Collection: c, RecordID: ids[0][i%64]}
		rev := state.minimum[key] + 1
		v := workloadVersion{raw: workloadRaw(i%64, i+2)}
		if (i/64)%4 == 2 {
			v = workloadVersion{deleted: true}
		}
		state.history[key] = map[int64]workloadVersion{rev: v}
		state.minimum[key] = rev
	}
	reader := lakeQueryReader(t, a, warehouse)
	began := time.Now()
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	captureMS := float64(time.Since(began)) / float64(time.Millisecond)
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: workloadCatalog(c.TenantID).Collections["devices"]}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
	var measurements []map[string]any
	for i := 0; i < 6; i++ {
		p, _ := workloadPlan(i)
		if p.Relation != "" {
			p.Relation = "self"
		} else {
			p.Collection = c.CollectionID
		}
		began = time.Now()
		got, err := reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
		executeMS := float64(time.Since(began)) / float64(time.Millisecond)
		if err != nil {
			t.Fatalf("retained shape %d: %v", i, err)
		}
		minimum := map[jsonprofile.RecordKey]int64{}
		for k, v := range state.minimum {
			minimum[k] = v
		}
		began = time.Now()
		raw, err := trafficOracle(ctx, warehouse, c, cut, state, minimum)
		oracleMS := float64(time.Since(began)) / float64(time.Millisecond)
		if err != nil {
			t.Fatalf("retained oracle %d: %v", i, err)
		}
		if !trafficAnswerMatches(got, queryOracle(t, raw, cat, p)) {
			t.Fatalf("wrong retained shape %d", i)
		}
		measurements = append(measurements, map[string]any{"shape": i, "execute_ms": executeMS, "oracle_ms": oracleMS})
	}
	// The exact failed immutable object, not a replacement/latest path.
	object := "s3://lake-preflight/preflight_1791646104425029093/01a1266d-fbf3-7092-badf-14beb8cccc7a/data/bucket_16__record_id_3=2/01a1266e-0d92-7fe6-8416-6d2507eaf7b4.parquet"
	began = time.Now()
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	var rows int
	if err = engine.QueryRowContext(ctx, `SELECT count(*) FROM read_parquet(?)`, object).Scan(&rows); err != nil || rows != 4 {
		t.Fatal("failed object read", rows, err)
	}
	report := map[string]any{"warehouse": warehouse, "snapshot": fmt.Sprint(cut.Snapshots()[0].SnapshotID), "capture_ms": captureMS, "shapes": measurements, "failed_object_rows": rows, "failed_object_open_and_read_ms": float64(time.Since(began)) / float64(time.Millisecond), "writes": 0, "retries": 0}
	wire, _ := json.Marshal(report)
	t.Logf("HANDOFF_RETAINED_DIAGNOSTIC %s", wire)
}
