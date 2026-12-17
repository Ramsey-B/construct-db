package architecture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestSegmentGCNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_GC") != "1" {
		t.Skip("explicit private native GC only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("segment_gc_%d", time.Now().UnixNano())
	c, x := segmentDefinition(t)
	s := segmentStore{db: openLake(t, ctx, binding, true), tenant: "a", catalog: c, index: x, guard: &segmentBarrier{binding: binding}}
	seed, target := segmentSeed()
	if err := s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	segmentTargets(t, ctx, s)
	initial := map[string]string{}
	for _, r := range seed {
		initial[r.ID] = string(r.Data)
	}
	if err := s.pin(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	reader := openLake(t, ctx, binding, false)
	old, done, err := s.begin(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if got, err := s.queryTx(ctx, old, "old", skewPlan(1)); err != nil || got != 64 {
		t.Fatal(got, err)
	}
	for i := 0; i < 24; i++ {
		r := segmentRecord{ID: target[i%len(target)], Data: json.RawMessage(`{"account":"a0","owner":"u7","items":[]}`)}
		if _, err = s.put(ctx, fmt.Sprintf("before-%d", i), r, ""); err != nil {
			t.Fatal(err)
		}
		if i%4 == 3 {
			result, err := s.reclaim(ctx, binding, "")
			if err != nil || result.Disposition != "reader_busy" || result.Files != 0 || result.Snapshots != 0 {
				t.Fatal("active native view not protected", result, err)
			}
		}
	}
	if got, err := s.queryTx(ctx, old, "old", skewPlan(1)); err != nil || got != 64 {
		t.Fatal("old native view", got, err)
	}
	done()
	// A crash between catalog expiration and object deletion must be resumable.
	if _, err = s.reclaim(ctx, binding, "after_expire"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	r, err := s.reclaim(ctx, binding, "")
	if err != nil || r.Files == 0 || r.After >= r.Before {
		t.Fatal("no physical reclamation", r, err)
	}
	scaleLog(t, "SEGMENT_GC_RETRY", r)
	reopened := s
	reopened.db = openLake(t, ctx, binding, false)
	got, err := reopened.view(ctx, "old")
	if err != nil || !reflect.DeepEqual(got, initial) {
		t.Fatal("leased generation lost during physical cleanup", err)
	}
	for v, want := range segmentQueryOracle(t, initial) {
		if got, err := reopened.query(ctx, "old", skewPlan(v)); err != nil || got != want {
			t.Fatal("old membership after GC", v, got, want, err)
		}
	}
	if err = s.release(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if _, err = s.put(ctx, fmt.Sprintf("after-%d", i), segmentRecord{ID: target[i%len(target)], Data: json.RawMessage(`{}`), Deleted: true}, ""); err != nil {
			t.Fatal(err)
		}
	}
	r, err = s.reclaim(ctx, binding, "after_delete")
	if !errors.Is(err, errLocatedCrash) || r.Files == 0 {
		t.Fatal("post-delete crash not exercised", r, err)
	}
	scaleLog(t, "SEGMENT_GC_DELETE_FAULT", r)
	r, err = s.reclaim(ctx, binding, "")
	if err != nil || r.Files != 0 || r.Before != r.After {
		t.Fatal("missing objects prevented cleanup retry", r, err)
	}
	if err = s.pin(ctx, "current"); err != nil {
		t.Fatal(err)
	}
	current, err := s.view(ctx, "current")
	if err != nil {
		t.Fatal(err)
	}
	for v, want := range segmentQueryOracle(t, current) {
		if got, err := reopened.query(ctx, "current", skewPlan(v)); err != nil || got != want {
			t.Fatal("current after cleanup", v, got, want, err)
		}
	}
	scaleLog(t, "SEGMENT_GC_COMPLETE", map[string]any{"binding": binding, "last_cleanup": r, "native_reader_blocks_cleanup": true, "old_logical_view_exact": true, "expiration_retry": true, "post_delete_retry": true, "orphan_cleanup": false, "distributed_fence": false, "production_api": false})
}
