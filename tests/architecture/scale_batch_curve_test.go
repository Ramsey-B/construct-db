package architecture

// Qualification-only size coalescing experiment, not the production outbox
// coalescer. Original 64-record batches arrive on a fixed clock and stay whole.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type curveBatch struct {
	Size, First, Last int // inclusive original batch arrival seconds, starting at 1
}

func curveSchedule(sizes []int) ([]curveBatch, error) {
	var out []curveBatch
	next := 1
	for _, size := range sizes {
		if size < 64 || size > 1024 || size%64 != 0 {
			return nil, fmt.Errorf("coalescing must preserve whole 64-record batches within 1024 records")
		}
		last := next + size/64 - 1
		out = append(out, curveBatch{size, next, last})
		next = last + 1
	}
	return out, nil
}

func TestCurveSchedule(t *testing.T) {
	plan, err := curveSchedule([]int{64, 256, 1024, 1024, 256, 64})
	if err != nil || len(plan) != 6 || plan[5].Last != 42 {
		t.Fatal(plan, err)
	}
	for _, b := range plan {
		if b.Last-b.First != b.Size/64-1 {
			t.Fatal("hidden fill time", b)
		}
	}
	for _, n := range []int{0, 1, 63, 65, 1025, 2048} {
		if _, err = curveSchedule([]int{n}); err == nil {
			t.Fatal("split/oversize batch admitted", n)
		}
	}
}

func curveWait(ctx context.Context, at time.Time) error {
	if delay := time.Until(at); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

type curveReads struct {
	Exact, Rejected, Errors int
	ByVariant               [5]int
	Latencies               []time.Duration
	MaxLateness             time.Duration
	Wrong                   []error
}

func curveReadLoad(ctx context.Context, start time.Time, seconds int, readers []*sql.DB, p locatedPublisher, wants [][5]int64) curveReads {
	type request struct {
		at time.Time
		v  int
	}
	type result struct {
		latency time.Duration
		v       int
		err     error
	}
	queue := make(chan request, 8)
	results := make(chan result, seconds*10)
	var wg sync.WaitGroup
	for _, db := range readers {
		wg.Add(1)
		go func(db *sql.DB) {
			defer wg.Done()
			for q := range queue {
				qctx, cancel := context.WithDeadline(ctx, q.at.Add(2*time.Second))
				tx, err := db.BeginTx(qctx, nil)
				if err == nil {
					err = skewRead(qctx, tx, p.c, p.x, q.v, wants)
					tx.Rollback()
				}
				cancel()
				results <- result{time.Since(q.at), q.v, err}
			}
		}(db)
	}
	var out curveReads
	for i := 0; i < seconds*10; i++ {
		at := start.Add(time.Duration(i) * time.Second / 10)
		if curveWait(ctx, at) != nil {
			break
		}
		out.MaxLateness = max(out.MaxLateness, time.Since(at))
		select {
		case queue <- request{at, i % 5}:
		default:
			out.Rejected++
		}
	}
	close(queue)
	wg.Wait()
	close(results)
	for r := range results {
		out.Latencies = append(out.Latencies, r.latency)
		if r.err != nil {
			out.Errors++
			out.Wrong = append(out.Wrong, r.err)
		} else {
			out.Exact++
			out.ByVariant[r.v]++
		}
	}
	return out
}

func skewBatchCurve(t *testing.T, ctx context.Context, p locatedPublisher, binding, ns string) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	plan, err := curveSchedule([]int{64, 256, 1024, 1024, 256, 64})
	if err != nil {
		t.Fatal(err)
	}
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	wants := [][5]int64{{}, o.counts}
	changed := map[int]*skewDocument{}
	batches := make([][]selectiveDelta, len(plan))
	sequence := 0
	for b, entry := range plan {
		for j := 0; j < entry.Size; j++ {
			i := skewFreshID(1000+sequence/64, sequence%64)
			sequence++
			if _, ok := changed[i]; ok {
				t.Fatal("repeated curve ID", i)
			}
			o.apply(skewBase(i), -1)
			var d *skewDocument
			switch j % 4 {
			case 0:
				d = &skewDocument{"a0", "u7", "replacement", []skewItem{{"active", "ready"}, {"rare-42", "ready"}, {"active", "ready"}}}
			case 1:
				d = &skewDocument{"a0", "u7", "empty", []skewItem{}}
			case 3:
				d = &skewDocument{"a1", "u8", "split", []skewItem{{"active", "other"}, {"decoy", "ready"}}}
			}
			changed[i] = d
			o.apply(d, 1)
			data := []byte("{}")
			if d != nil {
				data, err = json.Marshal(d)
				if err != nil {
					t.Fatal(err)
				}
			}
			batches[b] = append(batches[b], selectiveDelta{ID: fmt.Sprintf("s%d", i), Data: data, Deleted: d == nil})
		}
		wants = append(wants, o.counts)
	}
	scaleLog(t, "BATCH_CURVE_FIXTURE", map[string]any{"binding": binding, "locator": ns, "parents": 1000000, "fresh_ids": len(changed), "sizes": []int{64, 256, 1024, 1024, 256, 64}, "original_batches": 42, "arrival_records_per_second": 64, "qps": 10, "production_api": false})
	oldDB := openLake(t, ctx, binding, false)
	old, err := oldDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Rollback()
	if err = skewRead(ctx, old, p.c, p.x, 1, wants); err != nil {
		t.Fatal(err)
	}
	readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
	for _, db := range readers {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		for v := 0; v < 5; v++ {
			if e = skewRead(ctx, tx, p.c, p.x, v, wants); e != nil {
				t.Fatal(e)
			}
		}
		tx.Rollback()
	}
	start := time.Now()
	readDone := make(chan curveReads, 1)
	go func() { readDone <- curveReadLoad(ctx, start, 42, readers, p, wants) }()
	late := 0
	var latencies []time.Duration
	for b, entry := range plan {
		// Cannot publish a future API batch early just to report a better number.
		lastArrival := start.Add(time.Duration(entry.Last) * time.Second)
		if err = curveWait(ctx, lastArrival); err != nil {
			t.Fatal(err)
		}
		fileVisits := 0
		bytesRead := float64(0)
		p.trace = func(stage string, tx *sql.Tx, work func() error) error {
			at := time.Now()
			metrics := map[string]any{"batch": b, "size": entry.Size, "stage": stage}
			// Profile only the forward sweep. The reverse sweep avoids profiler
			// overhead; all publications still report stage/service wall time.
			if b < 3 && tx != nil && (strings.HasPrefix(stage, "verify_") || strings.HasPrefix(stage, "delete_") || stage == "index_delete") {
				m := rangeProfile(t, ctx, tx, work)
				fileVisits += m["files"].(int)
				bytesRead += m["profile_bytes_read"].(float64)
				metrics["profile"] = m
			} else if e := work(); e != nil {
				return e
			}
			metrics["elapsed_us"] = time.Since(at).Microseconds()
			scaleLog(t, "BATCH_CURVE_STAGE", metrics)
			return nil
		}
		at := time.Now()
		if err = p.publish(ctx, batches[b], false); err != nil {
			t.Fatal("curve publication", entry.Size, err)
		}
		finished := time.Now()
		service := finished.Sub(at)
		batchLate := 0
		for second := entry.First; second <= entry.Last; second++ {
			latency := finished.Sub(start.Add(time.Duration(second) * time.Second))
			latencies = append(latencies, latency)
			if latency > time.Second {
				late++
				batchLate++
			}
		}
		scaleLog(t, "BATCH_CURVE_PUBLICATION", map[string]any{"batch": b, "size": entry.Size, "profiled": b < 3, "service_us": service.Microseconds(), "service_us_per_record": float64(service.Microseconds()) / float64(entry.Size), "service_records_per_second": float64(entry.Size) / service.Seconds(), "fill_wait_us": int64(entry.Last-entry.First) * 1000000, "queue_wait_us": at.Sub(lastArrival).Microseconds(), "oldest_visibility_us": finished.Sub(start.Add(time.Duration(entry.First) * time.Second)).Microseconds(), "newest_visibility_us": finished.Sub(lastArrival).Microseconds(), "late_original_batches": batchLate, "file_visits": fileVisits, "profile_bytes_read": bytesRead})
		// Every publication's complete query vector, not only the final state.
		tx, e := p.db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		for v := 0; v < 5; v++ {
			if e = skewRead(ctx, tx, p.c, p.x, v, wants); e != nil {
				t.Fatal(e)
			}
		}
		tx.Rollback()
	}
	r := <-readDone
	for _, e := range r.Wrong {
		t.Log("BATCH_CURVE_QUERY_ERROR", e)
		if strings.Contains(e.Error(), "WRONG ANSWER") {
			t.Error(e)
		}
	}
	for _, db := range readers {
		db.Close()
	}
	if err = skewRead(ctx, old, p.c, p.x, 1, wants); err != nil {
		t.Fatal("old snapshot", err)
	}
	old.Rollback()
	oldDB.Close()
	skewBatchIntegrity(t, ctx, p.db, p.locator, changed, int64(len(wants)-1))
	passed := late == 0 && r.Errors == 0 && r.Rejected == 0 && r.Exact == 420 && capacityPercentile(r.Latencies, 95) <= 1000000 && r.MaxLateness <= 100*time.Millisecond
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "BATCH_CURVE_COMPLETE", map[string]any{"capacity_gate_passed": passed, "changes": len(changed), "original_batches": 42, "late_original_batches": late, "visibility_p95_us": capacityPercentile(latencies, 95), "offered_queries": 420, "exact_queries": r.Exact, "exact_by_variant": r.ByVariant, "query_errors": r.Errors, "rejected_queries": r.Rejected, "query_p95_us": capacityPercentile(r.Latencies, 95), "scheduler_max_lateness_us": r.MaxLateness.Microseconds(), "peak_cgroup_bytes": string(peak), "snapshot_exact": true, "production_api": false, "paid_model_calls": 0})
	if !passed {
		t.Error("batch curve freshness/capacity gate failed; exactness checks completed")
	}
}
