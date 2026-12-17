package fileplane

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestRouteIdentityAndBounds(t *testing.T) {
	for _, id := range []string{"", "a/b", "雪", strings.Repeat("x", 4096)} {
		prefixes := routePrefixes(id)
		if len(prefixes) != 65 || prefixes[0] != "" || prefixes[64] != routeHash(id) {
			t.Fatal("unbounded or incomplete route path")
		}
		for i, prefix := range prefixes {
			if len(prefix) != i || !strings.HasPrefix(prefixes[64], prefix) {
				t.Fatal("bad prefix")
			}
		}
	}
	if routeHash("") != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatal("hash protocol changed")
	}
	if routeSlice("a", "bc") == routeSlice("ab", "c") || routeSlice("a", "0") == routeSlice("b", "0") {
		t.Fatal("ambiguous slice identity")
	}
	for _, stage := range []string{"raw", "items"} {
		s := sliceSchema(stage)
		f, ok := s.FindFieldByName("slice")
		if !ok || f.Name != "slice" || !f.Required {
			t.Fatal("missing physical address")
		}
		r, err := record(s, []map[string]any{{"tenant": "a", "id": "id", "revision": 1, "body": "{}", "ordinal": 1, "slice": routeSlice("a", "0")}})
		if err != nil {
			t.Fatal(err)
		}
		r.Release()
	}
}

func TestComposeRoutedSlices(t *testing.T) {
	if os.Getenv("FILEPLANE_ROUTED") != "1" {
		t.Skip("explicit routed-slice qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	report := map[string]any{"profile": "routed-fileplane", "scale_qualified": false, "online_splitting": false, "physical_reclamation": false, "initial_slices_per_tenant": 16, "route_candidates_per_key": 65, "route_batch_keys": 64}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	_, err = p.CreateRouted(ctx, ns, []string{"a", "b"}, 1)
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	state := map[key]Mutation{}
	oracle := &soakOracle{}
	write := func(op string, changes []Mutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		plan := Plan{ns, op, base, changes}
		for _, stage := range []string{"raw", "items"} {
			prepared, e := p.Prepare(ctx, plan, stage, 1)
			l.must(e)
			l.commitAndClose(prepared)
		}
		l.must(p.Publish(ctx, plan, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
		l.must(oracle.apply(state, changes))
	}
	seed := soakMutations(0)
	for i := 0; i < 4; i++ {
		seed = append(seed, Mutation{"a", opaque("owner", i), 1, fmt.Sprintf(`{"account":"acct","user_id":%q,"department":%q,"items":[]}`, opaque("owner", i), fmt.Sprintf("d%d", i)), false})
	}
	seed = append(seed, Mutation{"b", seed[2].ID, 1, `{"items":[{"label":"other","price":99.00}]}`, false})
	write("seed", seed)
	old, err := p.PinCurrent(ctx, ns, "old-route-reader")
	l.must(err)
	oldWant := oracle.rows()
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: old.RawSnapshot, Items: old.ItemsSnapshot}), oldWant)
	l.must(err)
	l.check("routed_seed_exact_compound_join_and_tenant_isolation")
	target := routeHash(seed[2].ID)[:1]
	var targetIDs []string
	for _, m := range seed {
		if m.Tenant == "a" && !m.Delete && routeHash(m.ID)[:1] == target {
			targetIDs = append(targetIDs, m.ID)
		}
	}
	if len(targetIDs) < 2 {
		t.Fatal("fixture lacks two target IDs")
	}
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	files := func(bases map[string]string) map[string]bool {
		out := map[string]bool{}
		for _, stage := range []string{"raw", "items"} {
			for _, tenant := range []string{"a", "b"} {
				for i := 0; i < 16; i++ {
					prefix := fmt.Sprintf("%x", i)
					if tenant == "a" && prefix == target {
						continue
					}
					inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "inventory", routeSlice(tenant, prefix), bases}, stage)
					l.must(e)
					for path := range inv.DeletePaths {
						out["delete:"+path] = true
					}
					for path := range inv.DataPaths {
						out["data:"+path] = true
					}
				}
			}
		}
		return out
	}
	// Seed equality deletes predate every data file, so they cannot hide any
	// seed row. Track those exact files separately from later, necessary deletes.
	seedFiles := files(base)
	otherID := ""
	for _, m := range seed {
		if m.Tenant == "a" && !m.Delete && routeHash(m.ID)[:1] != target {
			otherID = m.ID
			break
		}
	}
	if otherID == "" {
		t.Fatal("missing live-delete control")
	}
	write("replace-delete", []Mutation{{"a", targetIDs[0], 20, soakBody(20, "changed", opaque("owner", 0), 2), false}, {"a", targetIDs[1], 20, "", true}, {"a", otherID, 20, soakBody(20, "other", opaque("owner", 1), 3), false}})
	base, err = soakBases(ctx, p, ns)
	l.must(err)
	unrelated := files(base)
	if len(unrelated) < 30 {
		t.Fatal("insufficient unrelated physical files")
	}
	m := SliceMaintenancePlan{ns, "repair-leaf", routeSlice("a", target), base}
	l.must(p.StageSliceRebuild(ctx, q, m, 1))
	beforeRaw, beforeItems := l.current(ns)
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: beforeRaw, Items: beforeItems}), oracle.rows())
	l.must(err)
	l.must(p.AdoptSliceRebuild(ctx, m, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, m.Operation, 1)
	l.must(err)
	next, err := soakBases(ctx, p, ns)
	l.must(err)
	afterFiles := files(next)
	retired, data, liveDeletes := 0, 0, 0
	for path := range unrelated {
		if !afterFiles[path] {
			if !strings.HasPrefix(path, "delete:") || !seedFiles[path] {
				t.Fatalf("unrelated data or necessary delete changed: %s", path)
			}
			retired++
		} else if strings.HasPrefix(path, "data:") {
			data++
		} else if !seedFiles[path] {
			liveDeletes++
		}
	}
	for path := range afterFiles {
		if !unrelated[path] {
			t.Fatalf("new unrelated file: %s", path)
		}
	}
	if liveDeletes != 2 {
		t.Fatal("missing unrelated live-delete controls")
	}
	report["unchanged_unrelated_data_files"], report["preserved_unrelated_live_delete_files"], report["retired_unrelated_obsolete_delete_references"] = data, liveDeletes, retired
	for _, stage := range []string{"raw", "items"} {
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "inventory", m.Slice, next}, stage)
		l.must(e)
		if inv.Data != 1 || inv.Deletes != 0 {
			t.Fatalf("slice repair left delete/data fanout: %+v", inv)
		}
		report[stage] = map[string]any{"selected_data_files": inv.Data, "selected_delete_files": inv.Deletes, "selected_bytes": inv.FileBytes, "metadata_opens": inv.Opens}
	}
	l.must(soakFinalOracle(ctx, p, q, ns, state))
	raw, items := l.current(ns)
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: raw, Items: items}), oracle.rows())
	l.must(err)
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: old.RawSnapshot, Items: old.ItemsSnapshot}), oldWant)
	l.must(err)
	l.must(p.ReleasePin(ctx, ns, "old-route-reader"))
	l.check("slice_scoped_replace_delete_repair_preserve_full_raw_array_and_old_view")
	// Real catalog commit race, not a preflight-only check. This synthetic
	// generation change is fault injection, NOT an online split implementation.
	stale := Plan{ns, "stale-route", next, []Mutation{{"a", targetIDs[0], 30, `{"items":[]}`, false}}}
	prepared, err := p.Prepare(ctx, stale, "raw", 1)
	l.must(err)
	defer prepared.DB.Close()
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_routing_domains SET version=version+1 WHERE namespace=$1`, ns)
	l.must(err)
	if _, err = prepared.Tx.Commit(ctx); err == nil || !strings.Contains(err.Error(), "route version") {
		t.Fatalf("stale physical route committed: %v", err)
	}
	var receipts int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2`, ns, stale.Operation).Scan(&receipts))
	if receipts != 0 {
		t.Fatal("stale route receipt survived rollback")
	}
	if _, err = p.Prepare(ctx, stale, "items", 1); err == nil {
		t.Fatal("intent rebound to new route version")
	}
	l.check("actual_catalog_commit_rejects_stale_route_version")
	// Fail closed on absent or overlapping directory entries, before file writes.
	missing := Plan{ns, "missing-route", next, []Mutation{{"unknown", "id", 1, `{}`, false}}}
	if _, err = p.Prepare(ctx, missing, "raw", 1); err == nil {
		t.Fatal("missing route accepted")
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_routes(namespace,tenant,prefix,slice,born) VALUES($1,'a','',$2,1)`, ns, routeSlice("a", ""))
	l.must(err)
	ambiguous := Plan{ns, "ambiguous-route", next, []Mutation{{"a", targetIDs[0], 31, `{}`, false}}}
	if _, err = p.Prepare(ctx, ambiguous, "raw", 1); err == nil {
		t.Fatal("overlapping routes accepted")
	}
	l.check("missing_and_ambiguous_routes_fail_closed")
	l.must(soakFinalOracle(ctx, p, q, ns, state))
}
