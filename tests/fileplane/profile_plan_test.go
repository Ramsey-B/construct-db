package fileplane

import (
	"strings"
	"testing"
	"time"
)

func TestProfilePlanBindings(t *testing.T) {
	a := profileAttempt{Namespace: "ns", Tenant: "t", Slice: "s", Prefix: "a", Reader: "pin", Generation: 1,
		Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawLocation: "raw", ItemsLocation: "items", RawSnapshot: 1, ItemsSnapshot: 2}, RouteVersion: 3}}
	base := profilePlanBinding(&a)
	for name, change := range map[string]func(*profileAttempt){
		"namespace":      func(a *profileAttempt) { a.Namespace += "x" },
		"tenant":         func(a *profileAttempt) { a.Tenant += "x" },
		"slice":          func(a *profileAttempt) { a.Slice += "x" },
		"prefix":         func(a *profileAttempt) { a.Prefix += "x" },
		"pin":            func(a *profileAttempt) { a.Reader += "x" },
		"generation":     func(a *profileAttempt) { a.Generation++ },
		"raw_location":   func(a *profileAttempt) { a.Source.RawLocation += "x" },
		"items_location": func(a *profileAttempt) { a.Source.ItemsLocation += "x" },
		"raw_snapshot":   func(a *profileAttempt) { a.Source.RawSnapshot++ },
		"items_snapshot": func(a *profileAttempt) { a.Source.ItemsSnapshot++ },
		"route":          func(a *profileAttempt) { a.Source.RouteVersion++ },
	} {
		b := a
		change(&b)
		if profilePlanBinding(&b) == base {
			t.Fatal("unbound", name)
		}
	}
	a.Token = "claim tokens rotate between turns, unlike the durable reader pin"
	if profilePlanBinding(&a) != base {
		t.Fatal("claim rotation invalidates same pinned attempt")
	}
	c := &nativeProfilePlanCache{plan: &nativeProfilePlan{binding: base}}
	c.clear()
	if c.plan != nil {
		t.Fatal("cache retained entry")
	}
	var absent *nativeProfilePlanCache
	absent.clear()
	trace := &loadWriteTrace{}
	trace.measure("admission_budget", 2*time.Millisecond)
	trace.measure("admission_budget", 3*time.Millisecond)
	if trace.Stages["admission_budget"] != (profileStageCost{Calls: 2, TotalUS: 5000, MaxUS: 3000}) {
		t.Fatal(trace)
	}
}

func qualifyProfilePlanReuse(l *live) {
	p, ctx := l.p, l.ctx
	ns, _ := loadSeed(l, 256)
	cache := &nativeProfilePlanCache{}
	step := func() profileLoadCost {
		m := &profileLoadMeter{}
		worked, err := p.profileStepCached(ctx, l.q, ns, m.hooks(), true, cache)
		l.must(err)
		if !worked {
			l.t.Fatal("expected profile work")
		}
		if m.snapshot().NativeUnits > 1 {
			l.t.Fatal("plan reuse exceeded unit budget")
		}
		return m.snapshot()
	}
	step()
	l.must(loadWrite(ctx, p, ns, "reuse-replace", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}))
	first, last := step(), step()
	if first.Stages["inventory"].Calls != 1 || first.Stages["unit_plan"].Calls != 1 || first.Stages["plan_cache_hit"].Calls != 0 ||
		last.Stages["inventory"].Calls != 0 || last.Stages["unit_plan"].Calls != 0 || last.Stages["plan_cache_hit"].Calls != 1 || last.EOFPasses != 1 {
		l.t.Fatal("pinned plan was not reused exactly once", first, last)
	}
	// Leave an attempt unfinished, then supersede it. Neither its source plan
	// nor a removed field may be promoted to evidence for the replacement.
	oldBody := strings.Replace(loadBody(0, 3), `"marker":true`, `"marker":true,"obsolete":true`, 1)
	l.must(loadWrite(ctx, p, ns, "reuse-old", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 3, Body: oldBody}}))
	if step().EOFPasses != 0 {
		l.t.Fatal("fixture did not leave unfinished attempt")
	}
	l.must(loadWrite(ctx, p, ns, "reuse-new", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 4, Body: loadBody(0, 4)}}))
	if stale := step(); stale.Superseded != 1 || stale.NativeUnits != 0 || cache.plan != nil {
		l.t.Fatal("stale plan reused", stale)
	}
	first = step()
	if first.Stages["inventory"].Calls != 1 || first.Stages["plan_cache_hit"].Calls != 0 {
		l.t.Fatal("replacement did not replan", first)
	}
	for i := 0; i < 8 && first.EOFPasses == 0; i++ {
		first = step()
	}
	status, summary, _, err := p.ReadSliceProfile(ctx, ns, routeSlice("load", ""))
	l.must(err)
	if status != "ready" || summary == nil || !summary.Complete {
		l.t.Fatal("replacement profile incomplete", status)
	}
	var records int64
	for _, s := range summary.Collections {
		records += s.RecordsProfiled
		for _, f := range s.Fields {
			if f.Path == `$["obsolete"]` {
				l.t.Fatal("superseded field survived")
			}
		}
	}
	if records != 256 {
		l.t.Fatal("replacement count", records)
	}
	// Idle polling releases the bounded entry; a restart starts empty as well.
	_, err = p.profileStepCached(ctx, l.q, ns, profileHooks{}, true, cache)
	l.must(err)
	if cache.plan != nil {
		l.t.Fatal("idle worker retained plan")
	}
	l.check("pinned_plan_reused_between_bounded_turns_but_superseding_write_replans_and_removes_old_field")
}
