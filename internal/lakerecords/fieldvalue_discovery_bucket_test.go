package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// Retained synthetic data only; pause publishers to compare identical immutable
// cuts. This is component parity/cost evidence, not an HTTP growth gate.
func TestDiscoverySessionBucketParity(t *testing.T) {
	tenant := os.Getenv("DISCOVERY_SESSION_TEST_TENANT")
	if tenant == "" {
		t.Skip("explicit retained discovery fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: "trino_application"}
	load, err := indexCostLoader(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	scope := fieldvalue.Scope{Tenant: tenant, Namespace: a.namespace, Collection: "items"}
	cut, err := a.CaptureFieldValueCut(ctx, scope, load)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseFieldValueCut(context.Background(), cut)
	native, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := native.QueryContext(ctx, `SELECT DISTINCT field_id,value_type FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=? AND value_type='string' ORDER BY field_id LIMIT 4`, cut.Snapshot.MetadataLocation, cut.Snapshot.SnapshotID, tenant, a.namespace, scope.Collection)
	if err != nil {
		native.Close()
		t.Fatal(err)
	}
	request := fieldvalue.BatchNominationRequest{MaxValues: 128, MaxFieldsPerValue: 16, MaxCandidates: 16}
	for rows.Next() {
		ref := fieldvalue.FieldRef{Scope: scope}
		if err = rows.Scan(&ref.FieldID, &ref.Type); err != nil {
			t.Fatal(err)
		}
		request.References = append(request.References, ref)
	}
	err = rows.Err()
	rows.Close()
	native.Close()
	if err != nil || len(request.References) == 0 {
		t.Fatal("missing reference fields", err)
	}
	var expected []byte
	for _, reuse := range []bool{false, true} {
		var opened atomic.Int32
		open := func(ctx context.Context) (*sql.DB, error) { opened.Add(1); return completeQueryReaderOpen(ctx) }
		var reader *FieldValueLakeReader
		if reuse {
			reader, err = NewReusableFieldValueLakeReader(a, open, load, 32)
		} else {
			reader, err = NewFieldValueLakeReader(a, open, load, 32)
		}
		if err != nil {
			t.Fatal(err)
		}
		for turn := 0; turn < 3; turn++ {
			start := time.Now()
			result, e := reader.NominateBatch(ctx, request)
			elapsed := time.Since(start)
			if e != nil {
				reader.Close()
				t.Fatal(e)
			}
			wire, e := json.Marshal(result)
			if e != nil {
				t.Fatal(e)
			}
			if expected == nil {
				expected = wire
			} else if !bytes.Equal(wire, expected) {
				reader.Close()
				t.Fatal("reuse changed source, ranking, overlap or truncation result")
			}
			t.Logf("discovery_reuse=%t turn=%d references=%d elapsed=%s engine_opens=%d", reuse, turn, len(request.References), elapsed, opened.Load())
		}
		if err = reader.Close(); err != nil {
			t.Fatal(err)
		}
		if reuse && opened.Load() != 1 {
			t.Fatal("more than one reusable discovery engine", opened.Load())
		}
	}
}
