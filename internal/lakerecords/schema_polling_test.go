package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestPendingSchemaPollKeepsReceiptChecksWithoutNativeReads(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	c := fieldValueScope(old.Coverage.Scope)
	key := jsonprofile.RecordKey{Collection: c, RecordID: "record"}
	op, err := a.IssueOperation(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.heads(namespace,scope,record_hash,record_id,admitted_revision) VALUES($1,$2,$3,$4,1)`, a.namespace, scopeKey(c), hashString(key.RecordID), key.RecordID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.receipts(namespace,scope,record_hash,operation_hash,operation_id,revision,deleted,digest,raw_size,input_size,complete,payload_revision,unchanged,lake_operation_id)
VALUES($1,$2,$3,$4,$5,1,false,'digest',0,0,true,1,true,$5)`, a.namespace, scopeKey(c), hashString(key.RecordID), hashString(op), op)
	if err != nil {
		t.Fatal(err)
	}
	nativeReads := 0
	stop := errors.New("native visibility verification reached")
	a.store.open = func(context.Context) (*sql.DB, error) { nativeReads++; return nil, stop }
	snapshot := TableSnapshot{TableUUID: old.Coverage.Source.TableUUID, SnapshotID: 11, MetadataLocation: "s3://schema-poll/v1.metadata.json"}
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	profile := func(id int64) schemacatalog.Generation {
		p, e := jsonprofile.New(schemaSnapshotIdentity(c, TableSnapshot{TableUUID: snapshot.TableUUID, SnapshotID: id}), jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		if e = p.Observe([]byte(`{"n":1}`)); e != nil {
			t.Fatal(e)
		}
		return schemacatalog.Generation{Revision: id, Profile: p.Summary()}
	}
	repo := &headerOnlyCatalog{g: profile(10)}
	api, err := NewCollectionAPI(a, reader, repo)
	if err != nil {
		t.Fatal(err)
	}
	after := []collectionapi.After{{RecordID: key.RecordID, OperationID: op}}
	for i := 0; i < 3; i++ {
		out, err := api.Schema(ctx, c, after)
		if !errors.Is(err, collectionapi.ErrNotReady) || out.State == "ready" || nativeReads != 0 {
			t.Fatal("pending poll read data", out, nativeReads, err)
		}
	}
	// Invalid and uncommitted receipts retain their original refusal path.
	if _, err := api.Schema(ctx, c, []collectionapi.After{{RecordID: key.RecordID}}); err == nil || nativeReads != 0 {
		t.Fatal("invalid token accepted", err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.receipts SET complete=false,raw=$2,payload_revision=NULL WHERE namespace=$1`, a.namespace, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := api.Schema(ctx, c, after); err == nil || out.State == "ready" || nativeReads != 0 {
		t.Fatal("unpublished receipt accepted", out, err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.receipts SET complete=true,raw=NULL,payload_revision=1 WHERE namespace=$1`, a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	// Matching metadata MUST still reach protected physical visibility checks.
	repo.g = profile(11)
	if out, err := api.Schema(ctx, c, after); err == nil || out.State == "ready" || nativeReads != 1 {
		t.Fatal("ready response bypassed visibility", out, nativeReads, err)
	}
}
