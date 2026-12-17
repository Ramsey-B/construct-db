package lakerecords

import (
	"context"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestSchemaObservationCacheBoundsExpiryAndEpoch(t *testing.T) {
	var cache schemaObservationCache
	c := jsonprofile.Collection{TenantID: "one", CollectionID: "arbitrary"}
	id := jsonprofile.Source{Collection: c, Slice: "current", Snapshot: "one"}
	epoch := schemaObservationEpoch{Requested: 1}
	cache.put(c, epoch, id)
	if got, ok := cache.get(c, epoch); !ok || got != id {
		t.Fatal("missing observation", got, ok)
	}
	for _, next := range []schemaObservationEpoch{
		{Requested: 2}, {Requested: 1, ActiveBatch: 2}, {Requested: 1, Maintenance: 1},
		{Requested: 1, MaintenanceActive: true}, {Requested: 1, MaintenanceDone: true},
	} {
		if _, ok := cache.get(c, next); ok {
			t.Fatal("publication transition retained hint", next)
		}
	}
	cache.entries[c] = schemaObservationEntry{epoch: epoch, id: id, until: time.Now().Add(-time.Second)}
	if _, ok := cache.get(c, epoch); ok {
		t.Fatal("expired native/control gap retained")
	}
	for i := 0; i < 3*schemaObservationEntries; i++ {
		next := jsonprofile.Collection{TenantID: fmt.Sprint(i), CollectionID: c.CollectionID}
		cache.put(next, epoch, jsonprofile.Source{Collection: next, Snapshot: "same"})
	}
	if len(cache.entries) != schemaObservationEntries {
		t.Fatal("catalog size changed cache budget", len(cache.entries))
	}
	if _, ok := cache.get(c, epoch); ok {
		t.Fatal("evicted tenant observation survived")
	}
}

func TestSchemaObservationCachePublicationAndProtectedCapture(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	c := fieldValueScope(old.Coverage.Scope)
	if _, err := (&SchemaSource{reader: &QueryReader{admission: a}}).AdoptRefresh(ctx, "", 16); err != nil {
		t.Fatal(err)
	}
	current := TableSnapshot{TableUUID: old.Coverage.Source.TableUUID, SnapshotID: 11, MetadataLocation: "s3://cache-proof/metadata/v1.metadata.json"}
	loads := 0
	r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { loads++; return current, nil }, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	first, err := r.observeSchemaIdentity(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := r.observeSchemaIdentity(ctx, c); err != nil || second != first || loads != 1 {
		t.Fatal("stable publication fetched catalog again", loads, err)
	}
	current.SnapshotID = 12 // Native commit ahead of its control notification.
	cut, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.ReleaseCut(context.Background(), cut)
	fresh, err := cut.SchemaIdentity(c.CollectionID)
	if err != nil || fresh == first || loads != 2 {
		t.Fatal("metadata cache authorized stale physical capture", fresh, loads, err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.schema_work SET requested=requested+1 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if observed, err := r.observeSchemaIdentity(ctx, c); err != nil || observed != fresh || loads != 3 {
		t.Fatal("new committed publication did not invalidate", observed, loads, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.observeSchemaIdentity(cancelled, c); err == nil || loads != 3 {
		t.Fatal("cached observation bypassed cancellation", loads, err)
	}
}
