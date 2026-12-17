package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestCaptureCatalogBoundedConcurrentLoads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var active, peak, calls atomic.Int32
	entered, release := make(chan struct{}, 16), make(chan struct{})
	names := make([]string, 16)
	want := map[string]TableSnapshot{}
	cut := QueryCut{tenant: "tenant", tables: map[string]TableSnapshot{}}
	for i := range names {
		names[i] = fmt.Sprintf("collection_%02d", i)
		table, _ := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: names[i]})
		want[table] = TableSnapshot{TableUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", MetadataLocation: fmt.Sprintf("s3://bucket/%d.metadata.json", i), SnapshotID: int64(i + 1)}
	}
	r := &QueryReader{load: func(ctx context.Context, table string) (TableSnapshot, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		calls.Add(1)
		entered <- struct{}{}
		select {
		case <-ctx.Done():
			return TableSnapshot{}, ctx.Err()
		case <-release:
			return want[table], nil
		}
	}}
	done := make(chan error, 1)
	go func() { done <- r.loadCutSnapshots(ctx, &cut, names) }()
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("two independent requests did not start", ctx.Err())
		}
	}
	if calls.Load() != 2 {
		t.Fatal("unbounded dispatch", calls.Load())
	}
	close(release)
	if err := <-done; err != nil || peak.Load() != 2 || active.Load() != 0 || calls.Load() != 16 {
		t.Fatal(err, peak.Load(), active.Load(), calls.Load())
	}
	for _, name := range names {
		table, _ := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name})
		if cut.tables[name].SnapshotID != want[table].SnapshotID {
			t.Fatal("snapshot mapped to wrong collection", name)
		}
	}
	// A second call must observe a new authoritative pointer, not reuse a cache.
	table, _ := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: names[0]})
	s := want[table]
	s.SnapshotID = 100
	want[table] = s
	if err := r.loadCutSnapshots(ctx, &cut, names[:1]); err != nil || cut.tables[names[0]].SnapshotID != 100 {
		t.Fatal("stale pointer reused", err)
	}
}

func TestCaptureCatalogFailureDrainsAndDiscards(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		entered := make(chan struct{})
		var active atomic.Int32
		cause := errors.New("catalog unavailable")
		if invalid {
			cause = ErrQueryCut
		}
		cut := QueryCut{tenant: "tenant", tables: map[string]TableSnapshot{}}
		bad, _ := tableName(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: "bad"})
		r := &QueryReader{load: func(ctx context.Context, table string) (TableSnapshot, error) {
			active.Add(1)
			defer active.Add(-1)
			if table == bad {
				select {
				case <-entered:
				case <-ctx.Done():
					return TableSnapshot{}, ctx.Err()
				}
				if invalid {
					return TableSnapshot{}, nil
				}
				return TableSnapshot{}, cause
			}
			close(entered)
			<-ctx.Done()
			return TableSnapshot{}, ctx.Err()
		}}
		if err := r.loadCutSnapshots(ctx, &cut, []string{"bad", "blocked"}); !errors.Is(err, cause) || len(cut.tables) != 0 || active.Load() != 0 {
			t.Fatal("failure did not drain/discard vector", err, cut.tables, active.Load())
		}
		cancel()
		if err := r.loadCutSnapshots(ctx, &cut, []string{"bad", "blocked"}); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled call accepted", err)
		}
	}
}
