package fileplane

import (
	"context"
	"time"
)

func qualifyIdleQueueProbes(l *live) {
	p, ctx := l.p, l.ctx
	ns, _ := loadSeed(l, 256)
	_, err := p.profileStepMode(ctx, l.q, ns, profileHooks{}, true)
	l.must(err)
	settled := false
	for i := 0; i < 64; i++ {
		worked, err := p.catalogStep(ctx, ns, nil)
		l.must(err)
		if !worked {
			settled = true
			break
		}
	}
	if !settled {
		l.t.Fatal("catalog did not settle")
	}
	// A concurrent writer can hold the publication lock while the queues are
	// empty. Neither poll should wait for it or acquire a profile session lock.
	tx, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	defer tx.Rollback()
	var epoch int64
	l.must(tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	meter := &profileLoadMeter{}
	worked, err := p.profileStepMode(probeCtx, nil, ns, meter.hooks(), true)
	l.must(err)
	if worked || meter.snapshot().Stages["claim"].Calls != 0 || meter.snapshot().Stages["session_lock"].Calls != 0 {
		l.t.Fatal("idle profile acquired claim/session lock", meter.snapshot())
	}
	worked, err = p.catalogStep(probeCtx, ns, nil)
	l.must(err)
	if worked {
		l.t.Fatal("idle catalog reported work")
	}
	l.must(tx.Rollback())
	// A negative hint is not cached: newly committed work is discovered and
	// reaches complete, current evidence without a caller-triggered refresh.
	l.must(loadWrite(ctx, p, ns, "after-idle-probe", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}))
	stop := loadWorker(l, ns, &profileLoadMeter{})
	defer stop()
	l.must(loadWaitReady(ctx, p, ns))
	status, summary, _, err := p.ReadSliceProfile(ctx, ns, routeSlice("load", ""))
	l.must(err)
	if status != "ready" || summary == nil || !summary.Complete {
		l.t.Fatal("new work missed after idle probe", status)
	}
	l.check("empty_profile_and_catalog_probes_do_not_wait_on_writer_lock_and_new_work_is_discovered")
}
