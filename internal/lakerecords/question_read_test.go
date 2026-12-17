package lakerecords

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// Use real pin registration, pruning and execution enrollment. Only the
// physical head lookup is substituted so advancing generation is deterministic.
func TestQuestionReadPins(t *testing.T) {
	ctx, a, held := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), held)
	var head, loads atomic.Int64
	head.Store(1)
	r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		loads.Add(1)
		return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: head.Load(), MetadataLocation: "s3://bucket/table/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	q := &questionRead{api: &CollectionAPI{admission: a, reader: r}, tenant: held.Coverage.Tenant, sources: map[string]*QueryCut{}}
	defer q.Close()
	if err = q.Pin(ctx, []string{"first", "unused"}); err != nil {
		t.Fatal(err)
	}
	head.Store(2)
	if err = q.Pin(ctx, []string{"first", "second"}); err != nil {
		t.Fatal(err)
	}
	selected := []string{"first", "second"}
	fork := func() (QueryCut, error) { return r.captureFrom(ctx, q.tenant, selected, nil, false, q.sources) }
	child, err := fork()
	if err != nil {
		t.Fatal(err)
	}
	defer r.ReleaseCut(context.Background(), child)
	if loads.Load() != 3 || len(child.tables) != 2 || child.tables["first"].SnapshotID != 1 || child.tables["second"].SnapshotID != 2 {
		t.Fatal("wrong vector", loads.Load(), child.Snapshots())
	}
	if _, err = r.captureFrom(ctx, q.tenant, []string{"unoffered"}, nil, false, q.sources); !errors.Is(err, ErrQueryCut) {
		t.Fatal("unoffered source", err)
	}
	if err = r.ReleaseCut(ctx, *q.sources["first"]); err != nil {
		t.Fatal(err)
	}
	if _, err = fork(); !errors.Is(err, ErrQueryCut) {
		t.Fatal("expired planning pin accepted", err)
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	use, err := r.beginCutExecution(ctx, child)
	if err != nil {
		t.Fatal("child lost protection", err)
	}
	if err = r.finishCutExecution(child, use); err != nil {
		t.Fatal(err)
	}
	var live int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1 AND until_at>clock_timestamp()`, a.namespace).Scan(&live); err != nil || live != 2 {
		t.Fatal("leaked planning pins", live, err)
	}
}
