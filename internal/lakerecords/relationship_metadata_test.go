package lakerecords

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestRelationshipSourceObservation(t *testing.T) {
	var calls atomic.Int32
	var snapshotID atomic.Int64
	snapshotID.Store(7)
	snapshot := func() TableSnapshot {
		return TableSnapshot{TableUUID: "12345678-1234-1234-1234-123456789012", SnapshotID: snapshotID.Load(), MetadataLocation: "s3://fixture/v1.metadata.json"}
	}
	// No admission/control database: observation cannot register pins or reads.
	r := &QueryReader{load: func(context.Context, string) (TableSnapshot, error) {
		calls.Add(1)
		return snapshot(), nil
	}}
	first, err := r.observeRelationshipSources(context.Background(), "tenant", "left", "right")
	if err != nil || calls.Load() != 2 || first[0] == first[1] {
		t.Fatal(first, calls.Load(), err)
	}
	for i, name := range []string{"left", "right"} {
		if first[i] != schemaSnapshotIdentity(jsonprofile.Collection{TenantID: "tenant", CollectionID: name}, snapshot()) {
			t.Fatal("source identity differs from captured snapshot")
		}
	}
	snapshotID.Add(1)
	second, err := r.observeRelationshipSources(context.Background(), "tenant", "left", "right")
	if err != nil || second[0] == first[0] || second[1] == first[1] || calls.Load() != 4 {
		t.Fatal("cached old source", second, err)
	}
	other, err := r.observeRelationshipSources(context.Background(), "other", "left", "right")
	if err != nil || other[0] == second[0] || other[1] == second[1] {
		t.Fatal("tenant identity lost", other, err)
	}
	if _, err := r.observeRelationshipSources(context.Background(), "tenant", "left", "left"); !errors.Is(err, ErrQueryCut) {
		t.Fatal("invalid vector accepted", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.observeRelationshipSources(ctx, "tenant", "left", "right"); !errors.Is(err, context.Canceled) || calls.Load() != 6 {
		t.Fatal("canceled observation loaded", err, calls.Load())
	}
	r.lifetime.closed = true
	if _, err := r.observeRelationshipSources(context.Background(), "tenant", "left", "right"); err == nil || calls.Load() != 6 {
		t.Fatal("closed reader loaded", err, calls.Load())
	}
}
