package lakecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Read only: retain the failed one-Step concurrent-query fixture and its unknown
// receipt. Never initialize a publisher, protect a new cut, or reconcile it here.
func TestLakeQueryProtectionUnknown(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_QUERY_PROTECTION_DIAGNOSTIC") != "1" {
		t.Skip("explicit retained unknown-outcome inspection")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db := queueControl(t)
	for i, warehouse := range []string{"preflight_1791665003235140139", "preflight_1791665276143921452"} {
		type intent struct {
			operation string
			raw       []byte
			revision  int64
			key       jsonprofile.RecordKey
		}
		rows, e := db.QueryContext(ctx, `SELECT r.operation_id,r.raw,r.revision,c.tenant,c.collection,h.record_id FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash) JOIN lake_admission.collections c USING(namespace,scope) WHERE r.namespace=$1 AND NOT r.complete ORDER BY r.seq LIMIT 8`, warehouse)
		if e != nil {
			t.Fatal(e)
		}
		var intents []intent
		for rows.Next() {
			var in intent
			if e = rows.Scan(&in.operation, &in.raw, &in.revision, &in.key.TenantID, &in.key.CollectionID, &in.key.RecordID); e != nil {
				rows.Close()
				t.Fatal(e)
			}
			intents = append(intents, in)
		}
		e = rows.Err()
		rows.Close()
		if e != nil || len(intents) != i+1 {
			t.Fatal("pending fixture changed", len(intents), e)
		}
		s, e := lakerecords.New(recordOpener(warehouse), "lake", "generic")
		if e != nil {
			t.Fatal(e)
		}
		a, e := lakerecords.NewAdmission(db, s, warehouse)
		if e != nil {
			t.Fatal(e)
		}
		for _, in := range intents {
			head, e := s.Head(ctx, in.key)
			if e != nil || head.Revision != in.revision || head.OperationID != in.operation || !bytes.Equal(head.Raw, in.raw) || head.Deleted {
				t.Fatal("retained committed record does not match pending intent", e)
			}
			receipt, e := a.Receipt(ctx, in.key, in.operation)
			if e != nil || receipt.Complete || receipt.Revision != in.revision {
				t.Fatal("unknown receipt changed", receipt, e)
			}
		}
		wire, _ := json.Marshal(map[string]any{"warehouse": warehouse, "pending_records": len(intents), "raw_operation_revision_match": true, "receipt_complete": false, "writes": 0})
		t.Logf("QUERY_PROTECTION_UNKNOWN %s", wire)
	}
}
