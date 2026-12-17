package schemacatalog

import (
	"context"
	"encoding/json"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// RangeTiming is optional, bounded per-turn diagnostic evidence. It contains no
// records, field values, paths or credentials and is never query authority.
type RangeTiming struct {
	Scope                 string
	BuildID               int64
	Phases                map[string]time.Duration
	Staged, Merged, Split int
	Restored, ReusedUnits int
	ReusedGroups          int
}
type rangeObserverKey struct{}

// WithRangeObserver installs a host-owned observer, not an HTTP/model option.
// The callback must be concurrency-safe and return promptly.
func WithRangeObserver(ctx context.Context, observe func(RangeTiming)) context.Context {
	return context.WithValue(ctx, rangeObserverKey{}, observe)
}

type rangeTimer struct {
	RangeTiming
	observe func(RangeTiming)
	last    time.Time
	name    string
}

func newRangeTimer(ctx context.Context) *rangeTimer {
	observe, _ := ctx.Value(rangeObserverKey{}).(func(RangeTiming))
	if observe == nil {
		return nil
	}
	return &rangeTimer{RangeTiming: RangeTiming{Phases: map[string]time.Duration{}}, observe: observe}
}
func (t *rangeTimer) bind(c jsonprofile.Collection) {
	if t == nil {
		return
	}
	wire, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	t.Scope = UnitDigest(string(wire))
}
func (t *rangeTimer) phase(name string) {
	if t == nil {
		return
	}
	now := time.Now()
	if t.name != "" {
		t.Phases[t.name] += now.Sub(t.last)
	}
	t.name, t.last = name, now
}
func (t *rangeTimer) finish() {
	if t == nil {
		return
	}
	t.phase("")
	t.observe(t.RangeTiming)
}
