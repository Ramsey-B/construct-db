package lakerecords

import (
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// PostgreSQL lookup/control test; completion is seeded explicitly. Actual
// publication and CRUD remain covered by the separate HTTP/bucket gate.
func TestReadAfterReceiptsControl(t *testing.T) {
	ctx, a, _ := countControlFixture(t)
	refs := make([]ReadAfter, 64)
	for i := range refs {
		c := jsonprofile.Collection{TenantID: fmt.Sprintf("tenant-%d", i%2), CollectionID: fmt.Sprintf("collection-%d", i%3)}
		ref := ReadAfter{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprintf("record-%d", i)}, OperationID: fmt.Sprintf("operation-%d", i)}
		refs[i] = ref
		scope := scopeKey(c)
		_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, a.namespace, scope, c.TenantID, c.CollectionID)
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.heads(namespace,scope,record_hash,record_id,admitted_revision) VALUES($1,$2,$3,$4,9)`, a.namespace, scope, hashString(ref.Key.RecordID), ref.Key.RecordID)
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.receipts(namespace,scope,record_hash,operation_hash,operation_id,revision,deleted,digest,raw_size,input_size,complete,payload_revision,unchanged,lake_operation_id) VALUES($1,$2,$3,$4,$5,9,false,'digest',0,0,true,3,true,$5)`, a.namespace, scope, hashString(ref.Key.RecordID), hashString(ref.OperationID), ref.OperationID)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Preserve requested order and duplicate references across collections/tenants.
	refs = append(refs, refs[0])
	out, err := a.readAfterReceipts(ctx, refs)
	if err != nil || len(out) != len(refs) {
		t.Fatal(err, len(out))
	}
	for i, ref := range refs {
		want, e := a.Receipt(ctx, ref.Key, ref.OperationID)
		if e != nil || !reflect.DeepEqual(out[i], want) {
			t.Fatalf("%d: %v %v/%v", i, e, out[i], want)
		}
	}
	first := refs[0]
	// A formerly complete receipt must be rechecked, not memoized.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.receipts SET complete=false,raw=$2,payload_revision=NULL,unchanged=NULL,lake_operation_id=NULL WHERE namespace=$1 AND operation_id=$3`, a.namespace, []byte("{}"), first.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	out, err = a.readAfterReceipts(ctx, []ReadAfter{first})
	if err != nil || out[0].Complete || out[0].PayloadRevision != 0 {
		t.Fatal(out, err)
	}
	// Full identity is checked even if hash columns have been corrupted.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.receipts SET operation_id='corrupt' WHERE namespace=$1 AND operation_hash=$2`, a.namespace, hashString(first.OperationID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.readAfterReceipts(ctx, []ReadAfter{first}); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	missing := ReadAfter{Key: first.Key}
	missing.Key.RecordID = "missing"
	missing.OperationID, err = a.IssueOperation(ctx, missing.Key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.readAfterReceipts(ctx, []ReadAfter{missing}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	foreign := missing
	foreign.Key.TenantID = "foreign"
	if _, err = a.readAfterReceipts(ctx, []ReadAfter{foreign}); !errors.Is(err, ErrInvalidOperation) {
		t.Fatal(err)
	}
	p, err := a.policy(ctx, a.control)
	if err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf("lq1.%d.%d.%s", p.now.Add(-2*time.Hour).UnixMicro(), p.now.Add(-time.Hour).UnixMicro(), "00000000000000000000000000000000")
	missing.OperationID = body + "." + hex.EncodeToString(operationMAC(p.secret, a.namespace, missing.Key, body))
	if _, err = a.readAfterReceipts(ctx, []ReadAfter{missing}); !errors.Is(err, ErrExpired) {
		t.Fatal(err)
	}
	if _, err = a.readAfterReceipts(ctx, make([]ReadAfter, MaxBatchRecords+1)); !errors.Is(err, ErrBatchLimit) {
		t.Fatal(err)
	}
	canceled := refs[1]
	canceled.OperationID = ""
	if _, err = a.readAfterReceipts(ctx, []ReadAfter{canceled}); err == nil {
		t.Fatal("invalid operation accepted")
	}
}
