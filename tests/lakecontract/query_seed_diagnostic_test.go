package lakecontract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakeQuerySeedDiagnostic(t *testing.T) {
	const warehouse = "preflight_1791662780226285531"
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_QUERY_SEED_DIAGNOSTIC") != "1" {
		t.Skip("explicit retained seed read-only diagnostic")
	}
	ctx := context.Background()
	control := queueControl(t)
	s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(control, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	reader := lakeQueryReader(t, a, warehouse)
	cut, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	rows, e := control.QueryContext(ctx, `SELECT h.record_id,r.revision,r.operation_id,r.raw FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash) WHERE r.namespace=$1 AND NOT r.complete ORDER BY h.record_id`, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	expected := map[string]lakerecords.Record{}
	for rows.Next() {
		var r lakerecords.Record
		r.Key.Collection = c
		if e = rows.Scan(&r.Key.RecordID, &r.Revision, &r.OperationID, &r.Raw); e != nil {
			t.Fatal(e)
		}
		expected[r.Key.RecordID] = r
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	if len(expected) != 4 {
		t.Fatal("fixture pending count changed", len(expected))
	}
	db, e := recordOpener(warehouse)(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	snap := cut.Snapshots()[0]
	rows, e = db.QueryContext(ctx, `SELECT record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
	if e != nil {
		t.Fatal(e)
	}
	var report []map[string]any
	count := 0
	for rows.Next() {
		var r lakerecords.Record
		r.Key.Collection = c
		var digest string
		var profile []byte
		var projected bool
		if e = rows.Scan(&r.Key.RecordID, &r.Revision, &r.OperationID, &r.Deleted, &r.Raw, &digest, &profile, &projected); e != nil {
			t.Fatal(e)
		}
		count++
		h := sha256.Sum256(r.Raw)
		profileErr := json.Unmarshal(profile, &r.Profile)
		valid := hex.EncodeToString(h[:]) == digest && !projected && profileErr == nil && r.Profile.Source.Collection == c && r.Profile.Source.Slice == r.Key.RecordID && r.Profile.Source.Snapshot == fmt.Sprint(r.Revision)
		if want, ok := expected[r.Key.RecordID]; ok {
			report = append(report, map[string]any{"id": r.Key.RecordID, "valid_evidence": valid, "raw_equal": bytes.Equal(r.Raw, want.Raw), "revision_equal": r.Revision == want.Revision, "operation_equal": r.OperationID == want.OperationID, "profile_source": r.Profile.Source})
		} else if !valid {
			t.Errorf("invalid existing seed row %s", r.Key.RecordID)
		}
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	for id, want := range expected {
		got, e := s.Head(ctx, want.Key)
		report = append(report, map[string]any{"head_id": id, "error": fmt.Sprint(e), "raw_equal": bytes.Equal(got.Raw, want.Raw), "revision_equal": got.Revision == want.Revision, "operation_equal": got.OperationID == want.OperationID})
	}
	after, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil || !reflect.DeepEqual(cut.Snapshots(), after.Snapshots()) {
		t.Fatal("diagnostic changed snapshot", e)
	}
	wire, _ := json.Marshal(map[string]any{"warehouse": warehouse, "snapshot": fmt.Sprint(snap.SnapshotID), "full_rows": count, "pending": len(expected), "checks": report, "writes": 0})
	t.Logf("SEED_DIAGNOSTIC %s", wire)
}
