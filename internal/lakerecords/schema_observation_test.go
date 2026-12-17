package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSchemaObservationIdentityAndGuards(t *testing.T) {
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}
	snapshot := TableSnapshot{TableUUID: "12345678-1234-1234-1234-123456789012", SnapshotID: 7, MetadataLocation: "s3://fixture/v1.metadata.json"}
	loads := 0
	r := &QueryReader{load: func(ctx context.Context, table string) (TableSnapshot, error) {
		loads++
		expected, _ := tableName(c)
		if table != expected {
			t.Fatal("wrong scoped table")
		}
		return snapshot, nil
	}}
	first, err := r.observeSchemaIdentity(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	cut := QueryCut{reader: r, tenant: c.TenantID, tables: map[string]TableSnapshot{c.CollectionID: snapshot}}
	pinned, err := cut.SchemaIdentity(c.CollectionID)
	if err != nil || first != pinned || loads != 1 {
		t.Fatal("identity differs from protected cut", err)
	}
	snapshot.SnapshotID++
	second, err := r.observeSchemaIdentity(context.Background(), c)
	if err != nil || second == first || loads != 2 {
		t.Fatal("observation cached an old source", err)
	}
	other := c
	other.TenantID = "other"
	if schemaSnapshotIdentity(other, snapshot) == second {
		t.Fatal("identity lacks tenant")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = r.observeSchemaIdentity(ctx, c); !errors.Is(err, context.Canceled) || loads != 2 {
		t.Fatal("cancellation ignored", err, loads)
	}
	snapshot.MetadataLocation = "invalid"
	if _, err = r.observeSchemaIdentity(context.Background(), c); !errors.Is(err, ErrQueryCut) {
		t.Fatal("malformed snapshot accepted", err)
	}
	r.lifetime.closed = true
	if _, err = r.observeSchemaIdentity(context.Background(), c); err == nil || loads != 3 {
		t.Fatal("closed reader accessed catalog", err, loads)
	}
}

func TestSchemaObservationCancellationAfterLoad(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &QueryReader{load: func(context.Context, string) (TableSnapshot, error) {
		cancel()
		return TableSnapshot{TableUUID: "12345678-1234-1234-1234-123456789012", SnapshotID: 1, MetadataLocation: "s3://fixture/v1.metadata.json"}, nil
	}}
	if _, err := r.observeSchemaIdentity(ctx, jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
