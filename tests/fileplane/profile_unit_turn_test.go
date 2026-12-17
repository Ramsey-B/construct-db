package fileplane

// Live proof that terminal publication shares the final bounded read turn,
// without admitting a second physical unit to that turn.
func qualifyNativeTerminalTurn(l *live) {
	p, ctx := l.p, l.ctx
	ns, _ := loadSeed(l, 256)
	slice := routeSlice("load", "")
	step := func() profileLoadCost {
		meter := &profileLoadMeter{}
		worked, err := p.profileStepMode(ctx, l.q, ns, meter.hooks(), true)
		l.must(err)
		if !worked {
			l.t.Fatal("native turn did not run")
		}
		return meter.snapshot()
	}
	first := step()
	status, summary, _, err := p.ReadSliceProfile(ctx, ns, slice)
	l.must(err)
	if status != "ready" || summary == nil || !summary.Complete || first.NativeUnits != 1 || first.NativeDataRows != 256 || first.EOFPasses != 1 {
		l.t.Fatal("single-file profile required an extra terminal turn", status, first)
	}
	l.must(loadWrite(ctx, p, ns, "two-changed-units", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}))
	first = step()
	status, _, _, err = p.ReadSliceProfile(ctx, ns, slice)
	l.must(err)
	if status != "pending" || first.NativeUnits != 1 || first.EOFPasses != 0 {
		l.t.Fatal("multiple changed units were read in one turn", status, first)
	}
	last := step()
	status, summary, _, err = p.ReadSliceProfile(ctx, ns, slice)
	l.must(err)
	if status != "ready" || summary == nil || !summary.Complete || last.NativeUnits != 1 || last.EOFPasses != 1 || first.NativeDataRows+last.NativeDataRows != 257 {
		l.t.Fatal("last changed unit did not finish exact bounded profile", status, first, last)
	}
	var count int64
	for _, s := range summary.Collections {
		count += s.RecordsProfiled
	}
	var pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&pins))
	if count != 256 || pins != 0 {
		l.t.Fatal("terminal merge lost coverage or pin cleanup", count, pins)
	}
	l.check("last_changed_unit_publishes_in_same_turn_without_exceeding_one_physical_unit_per_turn")
}
