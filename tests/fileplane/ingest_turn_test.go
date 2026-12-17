package fileplane

import "errors"

func qualifyMaintenanceContinuation(l *live) {
	p, ctx := l.p, l.ctx
	ns, _ := loadSeed(l, 1024)
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	_, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET packings=4 WHERE namespace=$1`, ns)
	l.must(err)
	before, err := soakBases(ctx, p, ns)
	l.must(err)
	stop := errors.New("qualification stop before reserved rewrite")
	prepared := 0
	_, err = p.ingestMaintenanceTurn(ctx, l.q, ns, ingestHooks{Prepared: func() error { prepared++; return stop }})
	if !errors.Is(err, stop) || prepared != 1 {
		l.t.Fatal("reservation waited for another parent turn", prepared, err)
	}
	var protected bool
	l.must(p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_rebuilds j JOIN qualification.file_domains d USING(namespace) JOIN qualification.file_reader_pins r ON r.namespace=d.namespace AND r.reader=j.plan->'plan'->>'Operation' WHERE j.namespace=$1 AND d.active_op IS NULL AND d.raw_location=$2 AND d.items_location=$3)`, ns, before["raw"], before["items"]).Scan(&protected))
	if !protected {
		l.t.Fatal("failed continuation lost reservation/source pin")
	}
	_, err = p.WriteCollection(ctx, CollectionPlan{ns, "blocked-during-continuation", before, []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}}, 1)
	if !errors.Is(err, ErrIngestBackpressure) {
		l.t.Fatal("continuation bypassed admission", err)
	}
	worked, err := p.ingestMaintenanceTurn(ctx, l.q, ns, ingestHooks{})
	l.must(err)
	if !worked {
		l.t.Fatal("reserved job did not recover")
	}
	var splits, jobs int
	l.must(p.DB.QueryRowContext(ctx, `SELECT splits,(SELECT count(*) FROM qualification.file_ingest_rebuilds WHERE namespace=$1) FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&splits, &jobs))
	if splits != 1 || jobs != 0 {
		l.t.Fatal("continuation replayed/lost split", splits, jobs)
	}
	meter := &profileLoadMeter{}
	stopWorker := loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stopWorker()
	l.must(err)
	if len(meter.snapshot().Errors) != 0 {
		l.t.Fatal(meter.snapshot())
	}
	l.check("automatic_maintenance_reservation_continues_same_turn_and_failure_keeps_pin_and_write_backpressure")
}
