package architecture

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// Small, bounded qualification samples; no per-request logs or native profiling
// on the offered-load path. Record rejected admissions separately in skewLoad.
type segmentReadCosts struct {
	mu     sync.Mutex
	stages map[string][]time.Duration
}

func (c *segmentReadCosts) add(stage string, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stages == nil {
		c.stages = map[string][]time.Duration{}
	}
	c.stages[stage] = append(c.stages[stage], d)
}

func (c *segmentReadCosts) report(t *testing.T, phase int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for stage, samples := range c.stages {
		var total time.Duration
		for _, d := range samples {
			total += d
		}
		scaleLog(t, "SEGMENT_READ_COST", map[string]any{"phase": phase, "stage": stage, "samples": len(samples), "total_us": total.Microseconds(), "p50_us": capacityPercentile(samples, 50), "p95_us": capacityPercentile(samples, 95)})
	}
	c.stages = nil
}

// Fixed segment count, schema, resources and target table. This measures data
// growth, not capacity, cold-cache performance or distributed execution.
func TestSegmentGrowthNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_GROWTH") != "1" {
		t.Skip("explicit native segment growth only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	checks := 0
	for _, parents := range []int{250000, 1000000, 4000000} {
		binding := fmt.Sprintf("segment_growth_%d", time.Now().UnixNano())
		c, x := segmentDefinition(t)
		s := segmentStore{db: openLake(t, ctx, binding, true), tenant: "a", catalog: c, index: x, rowLimit: 131072, hotLimit: 256, parts: 64}
		segmentLoadSeed(t, ctx, s, parents)
		o := skewOracle{related: map[string]int{}}
		for i := 0; i < parents; i++ {
			o.apply(skewBase(i), 1)
		}
		reader := openLake(t, ctx, binding, false)
		tx, err := reader.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		view, err := s.readView(ctx, tx, "")
		if err != nil {
			t.Fatal(err)
		}
		for round := 0; round < 2; round++ {
			for v, want := range o.counts {
				// Reverse variant order in the second round; never label the first
				// round cold, because seed/publication already touched the objects.
				if round == 1 {
					v = 4 - v
					want = o.counts[v]
				}
				metric := rangeProfile(t, ctx, tx, func() error {
					got, err := s.queryReadView(ctx, tx, view, skewPlan(v))
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("growth answer %d want %d", got, want)
					}
					return nil
				})
				metric["parents"], metric["round"], metric["variant"], metric["answer"] = parents, round, v, want
				metric["segments"], metric["binding"] = s.partCount(), binding
				scaleLog(t, "SEGMENT_GROWTH_PROFILE", metric)
				checks++
			}
		}
		tx.Rollback()
		reader.Close()
		s.db.Close()
	}
	scaleLog(t, "SEGMENT_GROWTH_COMPLETE", map[string]any{"exact_checks": checks, "sizes": []int{250000, 1000000, 4000000}, "segments": 64, "targets": 100000, "capacity_qualified": false, "production_api": false})
}
