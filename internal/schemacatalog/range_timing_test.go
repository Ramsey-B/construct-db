package schemacatalog

import (
	"context"
	"testing"
)

func TestRangeTimingOptional(t *testing.T) {
	quiet := newRangeTimer(context.Background())
	if quiet != nil {
		t.Fatal("uninstrumented turn allocated timer")
	}
	quiet.phase("decode")
	quiet.finish()
	calls := 0
	timer := newRangeTimer(WithRangeObserver(context.Background(), func(v RangeTiming) {
		calls++
		if v.BuildID != 7 || v.Staged != 1 || len(v.Phases) != 2 {
			t.Fatal("incomplete timing", v)
		}
		for _, name := range []string{"decode", "stage"} {
			if value, ok := v.Phases[name]; !ok || value < 0 {
				t.Fatal("missing phase", name)
			}
		}
	}))
	timer.BuildID, timer.Staged = 7, 1
	timer.phase("decode")
	timer.phase("stage")
	timer.finish()
	if calls != 1 {
		t.Fatal("observer not called once", calls)
	}
}
