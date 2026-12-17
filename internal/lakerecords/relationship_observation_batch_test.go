package lakerecords

import (
	"context"
	"errors"
	"jsonstorage/internal/jsonprofile"
	"sync/atomic"
	"testing"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/schemacatalog"
)

type batchObservationStore struct {
	schemacatalog.AutomaticRelationshipStore
	records []schemacatalog.AutomaticRelationshipRecord
}

func (s batchObservationStore) GetAutomaticRelationships(context.Context, string, []string) ([]schemacatalog.AutomaticRelationshipRecord, error) {
	return s.records, nil
}

func TestRelationshipObservationBatchBoundaries(t *testing.T) {
	var loads atomic.Int32
	var version atomic.Int64
	version.Store(1)
	var fail atomic.Bool
	rightTable, _ := tableName(jsonprofile.Collection{TenantID: "t", CollectionID: "right"})
	api := &CollectionAPI{reader: &QueryReader{load: func(_ context.Context, table string) (TableSnapshot, error) {
		loads.Add(1)
		if fail.Load() && table == rightTable {
			return TableSnapshot{}, errors.New("catalog failed")
		}
		return TableSnapshot{TableUUID: "12345678-1234-1234-1234-123456789012", SnapshotID: version.Load(), MetadataLocation: "s3://fixture/v1.metadata.json"}, nil
	}}}
	claims := []backgroundwork.Claim{}
	store := batchObservationStore{}
	for _, name := range []string{"right", "third"} {
		d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "left", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: name, Generation: 1}, Pairs: []schemacatalog.RelationPair{{Left: "key", Right: "key", Type: "string"}}}
		claims = append(claims, backgroundwork.Claim{JobID: name, Spec: backgroundwork.JobSpec{Tenant: "t", Target: name, Inputs: []backgroundwork.Revision{{Name: "candidate", Value: "v1"}}}})
		store.records = append(store.records, schemacatalog.AutomaticRelationshipRecord{ID: name, InputRevision: "v1", State: "candidate", Evidence: schemacatalog.AutomaticRelationshipEvidence{Definition: d}})
	}
	h := relationshipValidationHandler{api: api, store: store}
	ctx, closeScope := h.WithClaimBatch(context.Background(), claims)
	b := ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch)
	first, err := b.observe(ctx, "right", "t", store.records[0].Evidence.Definition)
	if err != nil || loads.Load() != 3 {
		t.Fatal(first, loads.Load(), err)
	}
	second, err := b.observe(ctx, "third", "t", store.records[1].Evidence.Definition)
	if err != nil || loads.Load() != 3 || first[0] != second[0] || relationshipBatchReads(ctx, "right") != 4 || relationshipBatchReads(ctx, "third") != 0 {
		t.Fatal("not shared or not charged", loads.Load(), err)
	}
	bad := store.records[1].Evidence.Definition
	bad.Right.Generation++
	for _, input := range []struct {
		job, tenant string
		d           schemacatalog.RelationDefinition
	}{{"outside", "t", bad}, {"third", "other", bad}, {"third", "t", bad}} {
		if _, err = b.observe(ctx, input.job, input.tenant, input.d); err == nil {
			t.Fatal("unbound member accepted")
		}
	}
	closeScope()
	if _, err = b.observe(ctx, "right", "t", store.records[0].Evidence.Definition); err == nil {
		t.Fatal("closed scope reused")
	}
	version.Store(2)
	ctx, closeScope = h.WithClaimBatch(context.Background(), claims)
	b = ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch)
	next, err := b.observe(ctx, "right", "t", store.records[0].Evidence.Definition)
	if err != nil || next[0] == first[0] || loads.Load() != 6 {
		t.Fatal("new batch reused old pointers", err, loads.Load())
	}
	closeScope()
	fail.Store(true)
	ctx, closeScope = h.WithClaimBatch(context.Background(), claims)
	defer closeScope()
	b = ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch)
	if got, e := b.observe(ctx, "right", "t", store.records[0].Evidence.Definition); e == nil || got[0].Snapshot != "" {
		t.Fatal("partial failure published", got, e)
	}
	if got, e := b.observe(ctx, "third", "t", store.records[1].Evidence.Definition); e != nil || got[0].Snapshot == "" {
		t.Fatal("unrelated member poisoned", got, e)
	}
	closeScope()
	parent, cancel := context.WithCancel(context.Background())
	ctx, closeScope = h.WithClaimBatch(parent, claims)
	defer closeScope()
	b = ctx.Value(relationshipBatchKey{}).(*relationshipObservationBatch)
	cancel()
	before := loads.Load()
	if _, e := b.observe(context.Background(), "right", "t", store.records[0].Evidence.Definition); !errors.Is(e, context.Canceled) || loads.Load() != before {
		t.Fatal("canceled scope loaded", e)
	}
}
