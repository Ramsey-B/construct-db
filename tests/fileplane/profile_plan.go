package fileplane

import (
	"context"

	"github.com/apache/iceberg-go/table"
)

// One worker-owned entry, never a process-wide/domain-growing cache. Its plan
// has already passed the inventory and native planner limits: 1 MiB metadata,
// 1 MiB planning reads per pass, at most eight physical files / 4 MiB data.
// No raw objects, private evidence, IO clients, or additional pins are retained.
// Not safe for concurrent use: the automatic worker calls profile turns serially.
type nativeProfilePlanCache struct{ plan *nativeProfilePlan }

type nativeProfilePlanBinding struct {
	Namespace, Tenant, Slice, Prefix, Reader string
	Generation                               int64
	Source                                   RoutedPublication
}

func profilePlanBinding(a *profileAttempt) nativeProfilePlanBinding {
	return nativeProfilePlanBinding{a.Namespace, a.Tenant, a.Slice, a.Prefix, a.Reader, a.Generation, a.Source}
}

type nativeProfilePlan struct {
	binding nativeProfilePlanBinding
	meta    table.Metadata
	tasks   []table.FileScanTask
}

func (c *nativeProfilePlanCache) clear() {
	if c != nil {
		c.plan = nil
	}
}

func (p *Plane) nativeProfilePlan(ctx context.Context, a *profileAttempt, hooks profileHooks, cache *nativeProfilePlanCache) (*nativeProfilePlan, error) {
	binding := profilePlanBinding(a)
	if cache != nil && cache.plan != nil && cache.plan.binding == binding {
		if hooks.StageMeasured != nil {
			hooks.StageMeasured("plan_cache_hit", 0)
		}
		return cache.plan, nil
	}
	cache.clear() // a failed replacement must not leave an older plan eligible
	base := map[string]string{"raw": a.Source.RawLocation, "items": a.Source.ItemsLocation}
	inventoryDone := hooks.stage("inventory")
	inv, err := p.PartitionInventory(ctx, MaintenancePlan{a.Namespace, "profile", a.Slice, base}, "raw")
	inventoryDone()
	if err != nil {
		return nil, err
	}
	planDone := hooks.stage("unit_plan")
	meta, tasks, err := p.profileUnitPlan(ctx, a, inv)
	planDone()
	if err != nil {
		return nil, err
	}
	plan := &nativeProfilePlan{binding, meta, tasks}
	if cache != nil {
		cache.plan = plan
	}
	return plan, nil
}
