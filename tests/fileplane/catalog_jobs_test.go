package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestCatalogRequestBounds(t *testing.T) {
	p := &Plane{}
	base := CatalogRequest{Tenant: "a", Collections: []string{"c"}, Limit: 16}
	for _, mutate := range []func(*CatalogRequest){func(r *CatalogRequest) { r.Limit = 17 }, func(r *CatalogRequest) { r.Collections = nil }, func(r *CatalogRequest) { r.Collections = []string{"a", "b", "c", "d", "e"} }, func(r *CatalogRequest) { r.Collections = []string{"c", "c"} }, func(r *CatalogRequest) { r.AfterFieldID = "bad" }, func(r *CatalogRequest) { r.AfterFieldID = strings.Repeat("a", 64) }, func(r *CatalogRequest) { r.Match = strings.Repeat("x", 129) }} {
		r := base
		mutate(&r)
		if _, err := p.ReadCatalog(context.Background(), "fp_1", r); err == nil {
			t.Fatal("unbounded request accepted")
		}
	}
	if !catalogMatches(`$["Software"][]["displayName"]`, "software name") || catalogMatches(`$["name"]`, "software name") {
		t.Fatal("lexical path matching")
	}
}

func TestCatalogPageByteBudget(t *testing.T) {
	var scopes []CatalogScopeCard
	for i := 0; i < 4; i++ {
		scopes = append(scopes, CatalogScopeCard{CollectionKey: fmt.Sprintf("%064x", i), Collection: strings.Repeat("c", 4096), Status: "ready", Complete: true})
	}
	var candidates []CatalogFieldCard
	for i := 0; i < 32; i++ {
		candidates = append(candidates, CatalogFieldCard{CollectionKey: scopes[i%4].CollectionKey, Field: jsonprofile.Field{ID: fmt.Sprintf("%064x", i+1), Path: `$["` + strings.Repeat("k", 1800) + `"]`, Documents: 1, Occurrences: 1, Types: map[string]int64{"string": 1}, DistinctApproximate: true, ValueCoverageComplete: true}})
	}
	r := CatalogRequest{Limit: 16}
	count := 0
	pages := 0
	for {
		out, err := catalogFieldPage(&CatalogPage{View: strings.Repeat("a", 64), Scopes: scopes, Fields: []CatalogFieldCard{}}, r, candidates)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(out)
		if len(b) > CatalogPageBytes || len(out.Fields) == 0 || len(out.Fields) >= 16 {
			t.Fatal("byte budget did not constrain page", len(b), len(out.Fields))
		}
		count += len(out.Fields)
		pages++
		if !out.More {
			break
		}
		r.AfterFieldID = out.AfterFieldID
	}
	if count != 32 || pages < 3 {
		t.Fatal("byte-limited continuation lost fields", count, pages)
	}
	_, err := catalogFieldPage(&CatalogPage{Scopes: []CatalogScopeCard{{Collection: strings.Repeat("x", CatalogPageBytes+1)}}}, CatalogRequest{Limit: 1}, nil)
	if !errors.Is(err, ErrCatalogPage) {
		t.Fatal("oversized headers accepted", err)
	}
}

func TestCatalogCrashChild(t *testing.T) {
	if os.Getenv("FILEPLANE_CATALOG_CRASH") != "1" {
		t.Skip("crash child only")
	}
	var ns string
	if err := json.NewDecoder(os.Stdin).Decode(&ns); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	_, err = p.catalogStep(ctx, ns, func(a *catalogAttempt) {
		if a.Status != "ready" {
			t.Fatal("expected completed pure merge", a.Status)
		}
		os.Exit(86)
	})
	t.Fatal("crash hook not reached", err)
}

func TestComposeCatalog(t *testing.T) {
	if os.Getenv("FILEPLANE_CATALOG") != "1" {
		t.Skip("explicit catalog qualification")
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
	report := map[string]any{"profile": "durable-collection-catalog", "scale_qualified": false, "model_calls": 0, "retrieval_root_limit": 4, "retrieval_field_limit": 16, "retrieval_byte_limit": CatalogPageBytes, "parent_fanout": 16, "split_migration_memberships_per_step": 8}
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
	_, err = p.CreateCollectionDomain(ctx, ns, []string{"a", "b"}, 0)
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	var scopes []jsonprofile.Collection
	for _, name := range []string{"devices", "users", "orders", "customers", "empty", "ambiguous"} {
		scopes = append(scopes, jsonprofile.Collection{TenantID: "a", CollectionID: name})
	}
	for i := 0; i < 10; i++ {
		scopes = append(scopes, jsonprofile.Collection{TenantID: "a", CollectionID: fmt.Sprintf("extra-%d", i)})
	}
	scopes = append(scopes, jsonprofile.Collection{TenantID: "b", CollectionID: "devices"})
	l.must(p.RegisterCollections(ctx, ns, scopes))
	write := func(op string, ms ...CollectionMutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}, 1)
		l.must(e)
		var physical int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_intents WHERE namespace=$1 AND operation=$2`, ns, op).Scan(&physical))
		if physical > 0 {
			_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
			l.must(e)
		}
	}
	m := func(collection, id string, rev int64, body string) CollectionMutation {
		return CollectionMutation{Tenant: "a", Collection: collection, ID: id, Revision: rev, Body: body, Delete: body == ""}
	}
	device := `{"id":"d1","owner":"u1","software":[{"name":"one","version":"1"},{"name":"two","version":"2"}]}`
	seed := []CollectionMutation{m("devices", "same", 1, device), m("users", "same", 1, `{"id":"u1","email":"hidden@example.invalid"}`), m("orders", "same", 1, `{"customerId":"c1","lines":[{"sku":"p1","quantity":2}]}`), m("customers", "same", 1, `{"id":"c1","region":"west"}`), {Tenant: "b", Collection: "devices", ID: "same", Revision: 1, Body: `{"other_tenant_secret":true}`}}
	for i := 0; i < 10; i++ {
		seed = append(seed, m(fmt.Sprintf("extra-%d", i), "id", 1, `{"state":"active"}`))
	}
	write("seed", seed...)
	read := func(tenant string, collections ...string) *CatalogPage {
		page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: tenant, Collections: collections, Limit: 16})
		l.must(e)
		return page
	}
	initial := read("a", "devices")
	if initial.Scopes[0].Status != "pending" || len(initial.Fields) != 0 {
		t.Fatal("unbuilt schema advertised current")
	}
	if read("a", "empty").Scopes[0].Status != "unknown" {
		t.Fatal("unwritten collection treated as proven empty")
	}
	// No profiler has run. A blocked catalog turn must yield, remain pending,
	// and rotate so another collection can make progress on the next turn.
	var blockedKey string
	blockedWorked, err := p.catalogStep(ctx, ns, func(a *catalogAttempt) {
		if a.Status != "pending" || a.Reason != "slice profile pending" {
			t.Fatal("expected blocked dependency", a)
		}
		blockedKey = a.Key
	})
	l.must(err)
	if blockedWorked || blockedKey == "" {
		t.Fatal("blocked catalog falsely reported progress")
	}
	next, err := p.catalogPrepare(ctx, ns)
	l.must(err)
	if next == nil || next.Key == blockedKey || next.Status != "pending" {
		t.Fatal("blocked node did not yield queue position", next)
	}
	var staleEvidence bool
	l.must(p.DB.QueryRowContext(ctx, `SELECT status<>'pending' OR summary IS NOT NULL OR merge_state IS NOT NULL OR string_ranges IS NOT NULL FROM qualification.file_catalog_nodes WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, blockedKey).Scan(&staleEvidence))
	if staleEvidence {
		t.Fatal("blocked catalog advertised evidence")
	}
	l.check("blocked_catalog_yields_to_profiling_rotates_fairly_and_exposes_no_stale_evidence")
	start := func() func() {
		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.RunCollectionProfiler(workerCtx, q, ns, 25*time.Millisecond, nil) }()
		return func() {
			stop()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("worker shutdown")
			}
		}
	}
	wait := func(collections ...string) *CatalogPage {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			page := read("a", collections...)
			ready := true
			for _, s := range page.Scopes {
				if s.Status == "refused" {
					t.Fatal("unexpected catalog refusal", s)
				}
				ready = ready && s.Status == "ready"
			}
			if ready {
				return page
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("catalog did not become ready")
		return nil
	}
	stop := start()
	wait("devices", "users", "orders", "customers")
	settle := func() {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			var n int
			l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending'`, ns).Scan(&n))
			if n == 0 {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("catalog backlog did not settle")
	}
	settle()
	stop()
	page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "a", Collections: []string{"devices", "orders"}, Match: "software name", Limit: 16})
	l.must(e)
	if len(page.Fields) != 1 || page.Fields[0].Field.Path != `$["software"][]["name"]` || len(page.Fields[0].Field.ArrayAncestors) != 1 {
		t.Fatal("array-aware lexical retrieval", page)
	}
	public, _ := json.Marshal(read("a", "devices", "users", "orders", "customers"))
	if len(public) > CatalogPageBytes || strings.Contains(string(public), "hidden@example.invalid") || strings.Contains(string(public), "hashes") || strings.Contains(string(public), "other_tenant_secret") {
		t.Fatal("raw/private/cross-tenant leakage")
	}
	other := read("b", "devices")
	if len(other.Fields) != 2 {
		t.Fatal("cross-tenant schema contamination")
	}
	l.check("automatic_materialization_and_bounded_array_aware_cards_across_it_and_commerce_scopes")
	for _, probe := range []struct {
		terms      []string
		collection string
	}{
		{[]string{"software", "version"}, "devices"},
		{[]string{"lines", "quantity"}, "orders"},
	} {
		discovered, err := p.SearchCatalogCollections(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: probe.terms})
		l.must(err)
		if len(discovered.Candidates) != 1 || discovered.Candidates[0].Collection != probe.collection || !discovered.LexicalComplete {
			t.Fatal("automatic structural discovery", discovered)
		}
	}
	l.check("background_root_publication_indexes_it_and_commerce_without_manual_discovery_trigger")
	// Version-bound pagination must return every matching field once.
	r := CatalogRequest{Tenant: "a", Collections: []string{"devices"}, Limit: 1}
	seen := map[string]bool{}
	for {
		page, e = p.ReadCatalog(ctx, ns, r)
		l.must(e)
		for _, f := range page.Fields {
			if seen[f.Field.ID] {
				t.Fatal("duplicate page field")
			}
			seen[f.Field.ID] = true
		}
		if !page.More {
			break
		}
		r.View = page.View
		r.AfterFieldID = page.AfterFieldID
	}
	if len(seen) != len(read("a", "devices").Fields) {
		t.Fatal("page omission")
	}
	var after string
	listed := map[string]bool{}
	for {
		pg, e := p.ListCatalogCollections(ctx, ns, "a", after, 3)
		l.must(e)
		for _, c := range pg.Collections {
			if listed[c.Key] {
				t.Fatal("duplicate collection cursor")
			}
			listed[c.Key] = true
		}
		if !pg.More {
			break
		}
		after = pg.AfterKey
	}
	if len(listed) != 14 {
		t.Fatal("bounded collection discovery", len(listed))
	}
	l.check("field_pagination_is_view_bound_and_collection_discovery_is_keyset_paged")
	usersBefore := read("a", "users").View
	deviceBefore := read("a", "devices").View
	write("noop", m("devices", "same", 2, device))
	if read("a", "devices").View != deviceBefore {
		t.Fatal("no-op invalidates catalog")
	}
	write("unrelated", m("orders", "same", 2, `{"customerId":"c1","total":9007199254740993}`))
	if read("a", "users").View != usersBefore || read("a", "devices").View != deviceBefore {
		t.Fatal("unrelated collection invalidation")
	}
	stop = start()
	wait("orders")
	stop()
	l.check("unchanged_payloads_and_unrelated_collection_writes_do_not_invalidate_catalog_views")
	// Finish after a newer write must fail, even if the raw table had already
	// been profiled. Pure preparation never changes published catalog state.
	write("prepare-stale", m("devices", "same", 3, `{"before":1}`))
	_, err = p.profileStep(ctx, q, ns, profileHooks{})
	l.must(err)
	a, err := p.catalogPrepare(ctx, ns)
	l.must(err)
	if a == nil || a.Status != "ready" {
		t.Fatal("prepared catalog", a)
	}
	write("newer", m("devices", "same", 4, `{"after":1}`))
	if err = p.catalogFinish(ctx, a); !errors.Is(err, ErrCatalogStale) {
		t.Fatal("stale catalog publication", err)
	}
	if _, err = p.ReadCatalog(ctx, ns, r); !errors.Is(err, ErrCatalogView) {
		t.Fatal("stale pagination accepted", err)
	}
	if read("a", "devices").Scopes[0].Status != "pending" {
		t.Fatal("write did not fence root")
	}
	_, err = p.profileStep(ctx, q, ns, profileHooks{})
	l.must(err)
	// Actual process death after preparing a ready result, before publication.
	input, _ := json.Marshal(ns)
	child := exec.CommandContext(ctx, "/fileplane.test", "-test.run=^TestCatalogCrashChild$", "-test.v")
	child.Env = append(os.Environ(), "FILEPLANE_CATALOG_CRASH=1")
	child.Stdin = strings.NewReader(string(input))
	output, childErr := child.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(childErr, &exitErr) || exitErr.ExitCode() != 86 {
		t.Fatalf("crash child %v %s", childErr, output)
	}
	stop = start()
	current := wait("devices")
	stop()
	if current.Scopes[0].RecordsProfiled != 1 {
		t.Fatal("crash recovery count")
	}
	l.check("concurrent_write_fences_prepared_catalog_and_process_restart_resumes_durable_pending_work")
	// Failed invalidation transaction cannot destroy a previously published root.
	before := read("a", "devices").View
	tx, err := p.DB.BeginTx(ctx, nil)
	l.must(err)
	var epoch int64
	l.must(tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch))
	l.must(invalidateCatalog(ctx, tx, ns, []catalogTarget{{jsonprofile.Collection{TenantID: "a", CollectionID: "devices"}, ""}}))
	l.must(tx.Rollback())
	if read("a", "devices").View != before {
		t.Fatal("rollback lost catalog")
	}
	l.check("catalog_invalidation_rolls_back_atomically")
	// Repeated updates reached the existing eight-file admission boundary.
	// Compact while still within that budget; do not raise the split/scan gate.
	maintenanceBase, err := soakBases(ctx, p, ns)
	l.must(err)
	maintenance := SliceMaintenancePlan{Namespace: ns, Operation: "catalog-compact", Slice: routeSlice("a", ""), Base: maintenanceBase}
	l.must(p.StageSliceRebuild(ctx, q, maintenance, 1))
	l.must(p.AdoptSliceRebuild(ctx, maintenance, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, maintenance.Operation, 1)
	l.must(err)
	// Snapshot changes and split migration both fence stale prepared evidence.
	write("before-split", m("devices", "same", 5, `{"stable":true}`))
	_, err = p.profileStep(ctx, q, ns, profileHooks{})
	l.must(err)
	a, err = p.catalogPrepare(ctx, ns)
	l.must(err)
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	split := SplitPlan{Namespace: ns, Operation: "catalog-split", Tenant: "a", Version: 1, Base: base}
	l.must(p.StageSplit(ctx, q, split, 1))
	l.must(p.AdoptSplit(ctx, split, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, split.Operation, 1)
	l.must(err)
	if err = p.catalogFinish(ctx, a); !errors.Is(err, ErrCatalogStale) {
		t.Fatal("split did not fence prepared catalog", err)
	}
	if read("a", "users").Scopes[0].Status != "pending" {
		t.Fatal("partially migrated split visible")
	}
	worked, err := p.catalogSplitStep(ctx, ns)
	l.must(err)
	if worked {
		t.Fatal("split used pending profiles as absence proofs")
	}
	// A false step can mean advisory-lock contention while the previous
	// dedicated session closes, not an empty queue. Wait for durable state.
	drainProfiles := func() {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			worked, e := p.profileStep(ctx, q, ns, profileHooks{})
			l.must(e)
			var pending int
			l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending'`, ns).Scan(&pending))
			if pending == 0 {
				return
			}
			if !worked {
				time.Sleep(25 * time.Millisecond)
			}
		}
		t.Fatal("profile queue did not drain")
	}
	drainProfiles()
	migration, err := p.catalogSplitPrepare(ctx, ns)
	l.must(err)
	if migration == nil || len(migration.Scopes) != 8 || migration.Skipped < 100 {
		t.Fatal("sparse split preparation", migration)
	}
	report["first_split_page_skipped_empty_children"] = migration.Skipped
	var raceCollection string
	for _, scope := range migration.Scopes {
		if strings.HasPrefix(scope.CollectionID, "extra-") {
			raceCollection = scope.CollectionID
			break
		}
	}
	if raceCollection == "" {
		t.Fatal("split race fixture")
	}
	write("split-proof-race", m(raceCollection, "id", 2, "\n"+`{"state":"active"}`))
	if err = p.catalogSplitFinish(ctx, migration); !errors.Is(err, ErrCatalogStale) {
		t.Fatal("stale child absence proof accepted", err)
	}
	drainProfiles()
	worked, err = p.catalogSplitStep(ctx, ns)
	l.must(err)
	if !worked {
		t.Fatal("ready sparse split did not migrate")
	}
	l.check("split_skips_proven_empty_children_and_fences_stale_absence_proofs")
	var migrations int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1`, ns).Scan(&migrations))
	if migrations != 1 {
		t.Fatal("split exceeded bounded membership page")
	}
	stop = start()
	wait("devices", "users", "orders", "customers")
	settle()
	stop()
	if read("a", "devices").Scopes[0].RecordsProfiled != 1 {
		t.Fatal("split duplicated counts")
	}
	var pending int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1`, ns).Scan(&pending))
	if pending != 0 {
		t.Fatal("split cursor not completed")
	}
	l.check("split_migration_is_bounded_recoverable_and_cannot_publish_partial_tree_coverage")
	// Two records on different leaf prefixes force a real parent union. Their
	// repeated field value must not be added as two distinct values.
	right := "right"
	for collectionRouteHash("devices", right)[:1] == collectionRouteHash("devices", "left")[:1] {
		right += "x"
	}
	write("array-union", m("devices", "left", 1, device), m("devices", right, 1, device))
	drainProfiles()
	raced := false
	for i := 0; i < 64 && !raced; i++ {
		_, e := p.catalogStep(ctx, ns, func(a *catalogAttempt) {
			if a.Key == catalogHash("a", "devices") && a.Prefix == "" && a.Status == "ready" {
				raced = true
				write("parent-race", m("devices", "left", 2, "\n"+device))
			}
		})
		l.must(e)
	}
	if !raced || read("a", "devices").Scopes[0].Status != "pending" {
		t.Fatal("stale merged parent became current")
	}
	l.check("write_to_child_invalidates_prepared_parent_union_without_reading_other_leaves")
	stop = start()
	wait("devices")
	stop()
	page, e = p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "a", Collections: []string{"devices"}, Match: "software name", Limit: 16})
	l.must(e)
	if len(page.Fields) != 1 || page.Fields[0].Field.DistinctEstimate != 2 || page.Fields[0].Field.Documents != 2 {
		t.Fatal("parent sketch union", page)
	}
	write("delete", m("devices", "left", 3, ""), m("devices", right, 2, ""))
	stop = start()
	wait("devices")
	stop()
	page, e = p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "a", Collections: []string{"devices"}, Match: "software", Limit: 16})
	l.must(e)
	if len(page.Fields) != 0 || !page.Scopes[0].Complete {
		t.Fatal("deleted schema retained")
	}
	l.check("parent_rebuild_preserves_distinct_overlap_and_removes_deleted_array_schema")
	base, err = soakBases(ctx, p, ns)
	l.must(err)
	nested := SplitPlan{Namespace: ns, Operation: "catalog-nested-split", Tenant: "a", Prefix: collectionRouteHash("devices", "same")[:1], Version: 2, Base: base}
	l.must(p.StageSplit(ctx, q, nested, 1))
	l.must(p.AdoptSplit(ctx, nested, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, nested.Operation, 1)
	l.must(err)
	if read("b", "devices").View != other.View {
		t.Fatal("another tenant's split invalidated view")
	}
	stop = start()
	wait("devices", "users", "orders", "customers")
	settle()
	stop()
	if read("a", "devices").Scopes[0].RecordsProfiled != 1 {
		t.Fatal("nested hierarchy coverage")
	}
	l.check("nested_split_rebuilds_multilevel_catalog_and_preserves_other_tenant_views")
	write("ambiguous", m("ambiguous", "id", 1, `{"x":1,"x":2}`))
	stop = start()
	amb := wait("ambiguous")
	stop()
	if amb.Scopes[0].Complete || amb.Scopes[0].RecordsProfiled != 0 {
		t.Fatal("ambiguous JSON became complete")
	}
	l.check("incomplete_profile_coverage_remains_explicit_at_catalog_root")
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "a", CollectionID: "recoverable"}, {TenantID: "a", CollectionID: "wide"}}))
	write("recoverable", m("recoverable", "id", 1, `{"ok":true}`))
	drainProfiles()
	var retrySlice string
	l.must(p.DB.QueryRowContext(ctx, `SELECT r.slice FROM qualification.file_routes r WHERE namespace=$1 AND tenant='a' AND retired IS NULL AND $2 LIKE prefix||'%'`, ns, collectionRouteHash("recoverable", "id")).Scan(&retrySlice))
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET merge_state=NULL WHERE namespace=$1 AND slice=$2`, ns, retrySlice)
	l.must(err)
	for i := 0; i < 64; i++ {
		_, e := p.catalogStep(ctx, ns, nil)
		l.must(e)
		if read("a", "recoverable").Scopes[0].Status == "refused" {
			break
		}
	}
	if read("a", "recoverable").Scopes[0].Status != "refused" {
		t.Fatal("missing private evidence accepted")
	}
	stop = start()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if read("a", "recoverable").Scopes[0].Status == "ready" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stop()
	if read("a", "recoverable").Scopes[0].Status != "ready" {
		t.Fatal("recovered dependency did not retry automatically")
	}
	l.check("rebuilt_leaf_dependency_unblocks_refused_catalog_without_caller_write")
	wideBody := func(prefix string) string {
		m := map[string]int{}
		for i := 0; i < 16; i++ {
			m[fmt.Sprintf("%s%d", prefix, i)] = i
		}
		b, e := json.Marshal(m)
		l.must(e)
		return string(b)
	}
	wideRight := "r"
	for collectionRouteHash("wide", wideRight)[:1] == collectionRouteHash("wide", "l")[:1] {
		wideRight += "x"
	}
	write("wide", m("wide", "l", 1, wideBody("a")), m("wide", wideRight, 1, wideBody("b")))
	stop = start()
	deadline = time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if read("a", "wide").Scopes[0].Status == "refused" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stop()
	wide := read("a", "wide")
	if wide.Scopes[0].Status != "refused" || wide.Scopes[0].Complete || len(wide.Fields) != 0 {
		t.Fatal("oversized union silently truncated", wide)
	}
	l.check("aggregate_field_growth_refuses_evidence_without_rejecting_raw_storage")
	var nodes int
	var metadataBytes int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(octet_length(merge_state)),0) FROM qualification.file_catalog_nodes WHERE namespace=$1`, ns).Scan(&nodes, &metadataBytes))
	report["catalog_nodes"] = nodes
	report["private_catalog_bytes"] = metadataBytes
	var collections int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_collections WHERE namespace=$1`, ns).Scan(&collections))
	report["catalog_collections"] = collections
	var emptyNodes int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND prefix<>'' AND status='ready' AND summary->>'coverage_complete'='true' AND summary->>'records_seen'='0'`, ns).Scan(&emptyNodes))
	if emptyNodes != 0 || nodes >= 100 {
		t.Fatal("sparse catalog retained empty amplification", emptyNodes, nodes)
	}
	report["ready_empty_nonroot_nodes"] = emptyNodes
	qualifyCatalogPruning(l)
	measureCatalogIndex(l, report)
}
