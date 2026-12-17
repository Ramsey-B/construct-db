package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"net/http"
	"testing"
	"time"
)

func countSharedCollection(t *testing.T, ctx context.Context, a *Admission, cut FieldValueCut, collection string) FieldValueCut {
	t.Helper()
	scope := scopeKey(jsonprofile.Collection{TenantID: cut.Coverage.Tenant, CollectionID: collection})
	_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scope, cut.Coverage.Tenant, collection)
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
SELECT namespace,$3,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(jsonprofile.Collection{TenantID: cut.Coverage.Tenant, CollectionID: cut.Coverage.Collection}), scope)
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: cut.Coverage.Tenant, Namespace: a.namespace, Collection: collection}, func(context.Context, string) (TableSnapshot, error) { return cut.Snapshot, nil })
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func countInventoryHTTP(t *testing.T, origin, method, path string, body any) []byte {
	t.Helper()
	wire, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, origin+path, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	wire, err = io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil || res.StatusCode < 200 || res.StatusCode >= 300 {
		t.Fatalf("catalog %s status=%d error=%v body=%s", path, res.StatusCode, err, wire)
	}
	return wire
}
