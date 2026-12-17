package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Read-only diagnosis of the retained batch249 failure. Never submit, publish,
// acknowledge or regenerate tokens here; retain pending evidence for recovery.
func TestLakeBalancedPublicationDiagnostic(t *testing.T) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse != "preflight_1792173213589917989" {
		t.Skip("explicit retained publication diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	table := "lake.generic." + ingestTable("exhibitions")
	var total, selected int
	if err := db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE record_id>='r012912' AND record_id<'r012976') FROM `+table).Scan(&total, &selected); err != nil {
		t.Fatal(err)
	}
	t.Logf("unfiltered total=%d pending_ids_present=%d", total, selected)
	var filtered int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM `+table+` WHERE tenant_id='acceptance-primary' AND collection_id='exhibitions' AND record_id>='r012912' AND record_id<'r012976'`).Scan(&filtered); err != nil {
		t.Fatal(err)
	}
	t.Logf("filtered pending_ids_present=%d", filtered)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	// Independent fresh-engine adapter reads verify exact bytes and revision at
	// both ends of the uncertain batch, without completing its receipts.
	for _, i := range []int{12912, 12975} {
		r, err := s.Head(ctx, jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "exhibitions"}, RecordID: fmt.Sprintf("r%06d", i)})
		t.Logf("head index=%d revision=%d raw_matches=%v error=%v", i, r.Revision, string(r.Raw) == coldArrayRaw(i), err)
	}
}

// Frozen recovery check for batch249. It may reconcile only the existing batch;
// no new operation tokens, source records, lake commits or retries are allowed.
func TestLakeBalancedPublicationRecovery(t *testing.T) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse != "preflight_1792173213589917989" {
		t.Skip("explicit retained publication recovery")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	control := queueControl(t)
	rows, err := control.QueryContext(ctx, `SELECT h.record_id,r.raw,r.lake_operation_id,r.payload_revision FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash) WHERE r.namespace=$1 AND NOT r.complete AND r.batch=249 ORDER BY h.record_id`, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	type expected struct {
		raw, operation string
		revision       int64
	}
	want := map[string]expected{}
	for rows.Next() {
		var id string
		var raw []byte
		var e expected
		if err := rows.Scan(&id, &raw, &e.operation, &e.revision); err != nil {
			t.Fatal(err)
		}
		if id != fmt.Sprintf("r%06d", 12912+len(want)) || string(raw) != coldArrayRaw(12912+len(want)) || e.revision != 1 {
			t.Fatal("pending batch does not match frozen recovery population")
		}
		e.raw = string(raw)
		want[id] = e
	}
	rowErr := rows.Err()
	rows.Close()
	if rowErr != nil || len(want) != 64 {
		t.Fatal("pending batch", len(want), rowErr)
	}
	code, body := management(t, "GET", "/catalog/v1/config?warehouse="+warehouse, nil)
	var cfg struct{ Defaults map[string]string }
	if code != 200 || json.Unmarshal(body, &cfg) != nil {
		t.Fatal("catalog configuration")
	}
	load, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, "http://catalog:8181/catalog/v1/"+cfg.Defaults["prefix"]+"/namespaces/generic/tables")
	if err != nil {
		t.Fatal(err)
	}
	before, err := load(ctx, ingestTable("exhibitions"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	actual, err := db.QueryContext(ctx, `SELECT record_id,revision,operation_id,deleted,decode(raw_bytes) FROM lake.generic.`+ingestTable("exhibitions")+` WHERE record_id>='r012912' AND record_id<'r012976'`)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for actual.Next() {
		var id string
		var e expected
		var deleted bool
		if err := actual.Scan(&id, &e.revision, &e.operation, &deleted, &e.raw); err != nil {
			t.Fatal(err)
		}
		w, ok := want[id]
		if !ok || seen[id] || deleted || e != w {
			t.Fatal("committed batch differs from durable pending evidence", id)
		}
		seen[id] = true
	}
	rowErr = actual.Err()
	actual.Close()
	if rowErr != nil || len(seen) != 64 {
		t.Fatal("committed batch", len(seen), rowErr)
	}
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := a.Step(ctx); !worked || err != nil {
		t.Fatal("single recovery turn", worked, err)
	}
	after, err := load(ctx, ingestTable("exhibitions"))
	if err != nil || after.SnapshotID != before.SnapshotID || after.MetadataLocation != before.MetadataLocation || after.TableUUID != before.TableUUID {
		t.Fatal("recovery changed the lake snapshot", err)
	}
	requireLayoutPopulation(t, ctx, control, warehouse, 12976)
	var pending int
	if err := control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1 AND NOT complete`, warehouse).Scan(&pending); err != nil || pending != 0 {
		t.Fatal("recovery left pending receipts", pending, err)
	}
	t.Logf("recovery exact_records=64 pending=0 population=12976 snapshot_unchanged=true snapshot=%d", after.SnapshotID)
}
