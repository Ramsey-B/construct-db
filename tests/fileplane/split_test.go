package fileplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestSplitBinding(t *testing.T) {
	s := SplitPlan{Namespace: "fp_1", Operation: "split", Tenant: "a'雪", Prefix: "a", Version: 1, Base: map[string]string{"raw": "s3://distributed-probe/warehouse/fp_1.db/raw/metadata/1.metadata.json", "items": "s3://distributed-probe/warehouse/fp_1.db/items/metadata/1.metadata.json"}}
	d, err := s.digest()
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*SplitPlan){func(s *SplitPlan) { s.Version++ }, func(s *SplitPlan) { s.Tenant = "b" }, func(s *SplitPlan) { s.Prefix = "b" }, func(s *SplitPlan) { s.Operation = "other" }} {
		n := s
		change(&n)
		other, err := n.digest()
		if err != nil || other == d {
			t.Fatal("unbound split identity", err)
		}
	}
	for _, prefix := range []string{"A", "'", strings.Repeat("a", 64)} {
		n := s
		n.Prefix = prefix
		if _, err := n.digest(); err == nil {
			t.Fatal("invalid prefix")
		}
	}
	for _, v := range []int64{0, -1, math.MaxInt64} {
		n := s
		n.Version = v
		if _, err := n.digest(); err == nil {
			t.Fatal("invalid version")
		}
	}
	for _, stage := range []string{"raw", "items"} {
		projection := s.projection(stage)
		if strings.Count(projection, " WHEN ") != 16 || !strings.Contains(projection, "sha256(to_utf8(id))") || strings.Contains(projection, s.Tenant) {
			t.Fatal("unbounded or unsafe projection")
		}
	}
	if sqlString(s.Tenant) != "'a''雪'" {
		t.Fatal("literal escaping")
	}
}

// Real process death after transaction commit, before returning an answer to
// the parent. Recovery is performed by another process with only the plan.
func TestSplitCrashChild(t *testing.T) {
	mode := os.Getenv("FILEPLANE_SPLIT_CHILD")
	if mode == "" {
		t.Skip("fault child only")
	}
	var s SplitPlan
	if err := json.NewDecoder(os.Stdin).Decode(&s); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	if mode == "commit" {
		if err = p.AdoptSplit(ctx, s, 1); err != nil {
			t.Fatal(err)
		}
		os.Exit(86)
	}
	if mode != "recover" {
		t.Fatal("unknown mode")
	}
	r, err := p.RecoverSplit(ctx, s)
	if err != nil || r.RouteVersion != s.Version+1 || r.RawSnapshot == 0 || r.ItemsSnapshot == 0 {
		t.Fatal("recovery", r, err)
	}
}

func TestComposeAtomicSplit(t *testing.T) {
	if os.Getenv("FILEPLANE_SPLIT") != "1" {
		t.Skip("explicit atomic-split qualification")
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
	report := map[string]any{"profile": "atomic-physical-split", "scale_qualified": false, "physical_reclamation": false, "children_per_split": 16}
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
	_, err = p.CreateRouted(ctx, ns, []string{"a", "b"}, 0)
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
	// The reused incremental decimal oracle requires every tenant-a item to
	// cost exactly 1.25. Vary null/empty strings without violating that fixture.
	seed = append(seed, Mutation{"a", "雪'opaque", 1, `{"items":[{"label":"","version":null,"price":1.25},{"label":null,"version":"","price":1.25}]}`, false}, Mutation{"b", seed[2].ID, 1, `{"items":[{"label":"other","price":99.00}]}`, false})
	write("seed", seed)
	write("replace-before", []Mutation{{"a", seed[2].ID, 20, soakBody(20, "changed", opaque("owner", 0), 2), false}, {"a", seed[3].ID, 20, "", true}})
	old, err := p.PinRoutedCurrent(ctx, ns, "old")
	l.must(err)
	if old.RouteVersion != 1 {
		t.Fatal("initial version")
	}
	oldWant := oracle.rows()
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	s := SplitPlan{Namespace: ns, Operation: "split-root", Tenant: "a", Version: 1, Base: base}
	stalePlan := Plan{ns, "stale-before-split", base, []Mutation{{"a", seed[2].ID, 30, `{"items":[]}`, false}}}
	stale, err := p.Prepare(ctx, stalePlan, "raw", 1)
	l.must(err)
	defer stale.DB.Close()
	// The other tenant's physical data is a control against a whole-table rewrite.
	unrelated := map[string]bool{}
	for _, stage := range []string{"raw", "items"} {
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "inventory", routeSlice("b", ""), base}, stage)
		l.must(e)
		for path := range inv.DataPaths {
			unrelated[path] = true
		}
	}
	l.must(p.StageSplit(ctx, q, s, 1))
	wrong := s
	wrong.Version++
	if err = p.AdoptSplit(ctx, wrong, 1); err == nil {
		t.Fatal("candidate adopted with a different routing plan")
	}
	if err = p.AdoptSplit(ctx, s, 2); err == nil {
		t.Fatal("candidate adopted by a different epoch")
	}
	assertUnpublished := func() {
		current, e := p.PinRoutedCurrent(ctx, ns, "check")
		l.must(e)
		if current != old {
			t.Fatal("mixed publication", current, old)
		}
		l.must(p.ReleasePin(ctx, ns, "check"))
		for _, stage := range []string{"raw", "items"} {
			var location string
			l.must(p.DB.QueryRowContext(ctx, `SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2`, ns, stage).Scan(&location))
			if location != base[stage] {
				t.Fatal("partial catalog publication")
			}
		}
		var count int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2`, ns, s.Operation).Scan(&count))
		if count != 0 {
			t.Fatal("partial receipts")
		}
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_routes WHERE namespace=$1 AND tenant='a'`, ns).Scan(&count))
		if count != 1 {
			t.Fatal("partial child directory")
		}
		if _, e = p.RecoverSplit(ctx, s); e == nil {
			t.Fatal("unpublished recovery succeeded")
		}
	}
	assertUnpublished()
	injected := errors.New("injected rollback")
	visibleDuringCommit := func() error {
		var raw, items, catalogRaw, catalogItems string
		var version int64
		// A different connection observes only the complete OLD publication,
		// even while this transaction holds a partially updated catalog/directory.
		e := p.DB.QueryRowContext(ctx, `SELECT d.raw_location,d.items_location,r.version,(SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name='raw'),(SELECT metadata_location FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name='items') FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE namespace=$1`, ns).Scan(&raw, &items, &version, &catalogRaw, &catalogItems)
		if e != nil {
			return e
		}
		if raw != base["raw"] || items != base["items"] || catalogRaw != raw || catalogItems != items || version != 1 {
			return errors.New("uncommitted partial state visible")
		}
		return injected
	}
	if err = p.adoptSplit(ctx, s, 1, visibleDuringCommit, nil); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	assertUnpublished()
	if err = p.adoptSplit(ctx, s, 1, nil, visibleDuringCommit); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	assertUnpublished()
	l.check("rollback_after_raw_and_after_routes_leaves_both_heads_directory_and_receipts_unchanged")
	child := func(mode string) {
		b, e := json.Marshal(s)
		l.must(e)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSplitCrashChild$", "-test.v")
		cmd.Env = append(os.Environ(), "FILEPLANE_SPLIT_CHILD="+mode)
		cmd.Stdin = bytes.NewReader(b)
		out, e := cmd.CombinedOutput()
		if mode == "commit" {
			var exit *exec.ExitError
			if !errors.As(e, &exit) || exit.ExitCode() != 86 {
				t.Fatalf("commit child: %v %s", e, out)
			}
		} else if e != nil {
			t.Fatalf("recover child: %v %s", e, out)
		}
	}
	child("commit")
	child("recover")
	publication, err := p.RecoverSplit(ctx, s)
	l.must(err)
	if publication.RouteVersion != 2 {
		t.Fatal("wrong split receipt")
	}
	_, err = p.CloseLifecycleOperation(ctx, ns, s.Operation, 1)
	l.must(err)
	l.check("process_exit_after_atomic_commit_and_fresh_process_receipt_recovery")
	if _, err = stale.Tx.Commit(ctx); err == nil {
		t.Fatal("stale writer committed")
	}
	l.must(stale.DB.Close())
	var receipts int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2`, ns, stalePlan.Operation).Scan(&receipts))
	if receipts != 0 {
		t.Fatal("stale receipt")
	}
	l.check("writer_prepared_before_split_cannot_commit_after_publication")
	l.must(soakFinalOracle(ctx, p, q, ns, state))
	current, err := p.PinRoutedCurrent(ctx, ns, "new")
	l.must(err)
	for _, reader := range []string{"old", "new"} {
		pin := old
		if reader == "new" {
			pin = current
		}
		slice, e := p.ResolvePinnedRoute(ctx, ns, reader, "a", seed[2].ID)
		l.must(e)
		prefix := ""
		if reader == "new" {
			prefix = routeHash(seed[2].ID)[:1]
		}
		if slice != routeSlice("a", prefix) {
			t.Fatal("reader routed through wrong generation")
		}
		result, e := q.Query(ctx, fmt.Sprintf("SELECT count(*) FROM lake.%s.raw FOR VERSION AS OF %d WHERE slice=%s AND tenant='a' AND id=%s", ns, pin.RawSnapshot, sqlString(slice), sqlString(seed[2].ID)))
		l.must(e)
		if len(result.Rows) != 1 || string(result.Rows[0][0]) != "1" {
			t.Fatal("selective pinned query", result.Rows)
		}
	}
	l.must(p.ReleasePin(ctx, ns, "new"))
	next, err := soakBases(ctx, p, ns)
	l.must(err)
	for _, stage := range []string{"raw", "items"} {
		parent, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "inventory", routeSlice("a", ""), next}, stage)
		l.must(e)
		if parent.Data != 0 || parent.Deletes != 0 {
			t.Fatal("parent remains live")
		}
		control, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "inventory", routeSlice("b", ""), next}, stage)
		l.must(e)
		for path := range control.DataPaths {
			if !unrelated[path] {
				t.Fatal("unrelated data rewritten")
			}
			delete(unrelated, path)
		}
	}
	if len(unrelated) != 0 {
		t.Fatal("unrelated data lost")
	}
	l.check("full_raw_array_oracle_selective_old_new_pins_and_unrelated_data_preserved")
	write("replace-after", []Mutation{{"a", seed[2].ID, 40, soakBody(40, "after", opaque("owner", 0), 3), false}, {"a", seed[4].ID, 40, "", true}})
	l.must(soakFinalOracle(ctx, p, q, ns, state))
	// A second split proves variable-depth addressing, not fixed 16 buckets.
	next, err = soakBases(ctx, p, ns)
	l.must(err)
	s2 := SplitPlan{Namespace: ns, Operation: "split-child", Tenant: "a", Prefix: routeHash(seed[2].ID)[:1], Version: 2, Base: next}
	l.must(p.StageSplit(ctx, q, s2, 1))
	l.must(p.AdoptSplit(ctx, s2, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, s2.Operation, 1)
	l.must(err)
	l.must(soakFinalOracle(ctx, p, q, ns, state))
	latest, err := p.PinRoutedCurrent(ctx, ns, "latest")
	l.must(err)
	if latest.RouteVersion != 3 {
		t.Fatal("second version")
	}
	slice, err := p.ResolvePinnedRoute(ctx, ns, "latest", "a", seed[2].ID)
	l.must(err)
	if slice != routeSlice("a", routeHash(seed[2].ID)[:2]) {
		t.Fatal("nested child address")
	}
	recovered, err := p.RecoverSplit(ctx, s)
	l.must(err)
	if recovered != publication {
		t.Fatal("receipt changed after later split")
	}
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: latest.RawSnapshot, Items: latest.ItemsSnapshot}), oracle.rows())
	l.must(err)
	next, err = soakBases(ctx, p, ns)
	l.must(err)
	retentionPlan := MaintenancePlan{ns, "retain-after-split", routeSlice("a", s2.Prefix), next}
	retention, err := p.PrepareRetention(ctx, retentionPlan, 1, 2)
	l.must(err)
	l.must(p.CommitRetention(ctx, retention))
	_, err = p.CloseLifecycleOperation(ctx, ns, retentionPlan.Operation, 1)
	l.must(err)
	for _, stage := range []string{"raw", "items"} {
		result, e := q.Query(ctx, fmt.Sprintf("SELECT DISTINCT tenant,id,slice FROM lake.%s.%s", ns, stage))
		l.must(e)
		for _, row := range result.Rows {
			if len(row) != 3 {
				t.Fatal("address row shape")
			}
			var tenant, id, address string
			l.must(json.Unmarshal(row[0], &tenant))
			l.must(json.Unmarshal(row[1], &id))
			l.must(json.Unmarshal(row[2], &address))
			prefix := ""
			if tenant == "a" {
				prefix = routeHash(id)[:1]
				if prefix == s2.Prefix {
					prefix = routeHash(id)[:2]
				}
			}
			if address != routeSlice(tenant, prefix) {
				t.Fatal("misrouted raw or array row")
			}
		}
	}
	_, err = soakCheck(ctx, q, soakReadSQL(ns, soakView{Raw: old.RawSnapshot, Items: old.ItemsSnapshot}), oldWant)
	l.must(err)
	oldSlice, err := p.ResolvePinnedRoute(ctx, ns, "old", "a", seed[2].ID)
	l.must(err)
	if oldSlice != routeSlice("a", "") {
		t.Fatal("retention changed old route")
	}
	l.must(p.ReleasePin(ctx, ns, "old"))
	l.must(p.ReleasePin(ctx, ns, "latest"))
	if _, err = p.ResolvePinnedRoute(ctx, ns, "old", "a", seed[2].ID); err == nil {
		t.Fatal("released pin resolved")
	}
	l.check("post_split_replace_delete_nested_split_exact_joins_and_immutable_historical_receipt")
	l.check("all_raw_array_addresses_match_directory_and_old_pin_survives_retention")
	// A tenant without array elements must be splittable. Its other tenant is
	// a nonempty control, so "no-op" cannot mean ignore the entire items table.
	emptyNS := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	_, err = p.CreateRouted(ctx, emptyNS, []string{"a", "b"}, 0)
	l.must(err)
	l.must(p.EnableLifecycle(ctx, emptyNS))
	emptyState := map[key]Mutation{}
	emptyWrite := func(op string, mutations []Mutation) {
		b, e := soakBases(ctx, p, emptyNS)
		l.must(e)
		plan := Plan{emptyNS, op, b, mutations}
		for _, stage := range []string{"raw", "items"} {
			prepared, e := p.Prepare(ctx, plan, stage, 1)
			l.must(e)
			l.commitAndClose(prepared)
		}
		l.must(p.Publish(ctx, plan, 1))
		_, e = p.CloseLifecycleOperation(ctx, emptyNS, op, 1)
		l.must(e)
		applyState(emptyState, plan)
	}
	emptyWrite("seed", []Mutation{{"a", "no-array", 1, `{"nested":{"active":true}}`, false}, {"b", "control", 1, `{"items":[{"label":"other","price":99.00}]}`, false}})
	b, err := soakBases(ctx, p, emptyNS)
	l.must(err)
	_, originalItems := l.current(emptyNS)
	emptySplit := SplitPlan{Namespace: emptyNS, Operation: "split-empty-items", Tenant: "a", Version: 1, Base: b}
	l.must(p.StageSplit(ctx, q, emptySplit, 1))
	l.must(p.AdoptSplit(ctx, emptySplit, 1))
	_, err = p.CloseLifecycleOperation(ctx, emptyNS, emptySplit.Operation, 1)
	l.must(err)
	emptyPublication, err := p.RecoverSplit(ctx, emptySplit)
	l.must(err)
	if emptyPublication.ItemsSnapshot != originalItems || emptyPublication.ItemsLocation == b["items"] {
		t.Fatal("empty stage did not preserve snapshot with a new fenced metadata pointer")
	}
	l.must(soakFinalOracle(ctx, p, q, emptyNS, emptyState))
	emptyWrite("add-array-after", []Mutation{{"a", "no-array", 2, `{"items":[{"label":"later","price":1.25}]}`, false}})
	l.must(soakFinalOracle(ctx, p, q, emptyNS, emptyState))
	prefix := "0"
	if routeHash("no-array")[:1] == prefix {
		prefix = "1"
	}
	b, err = soakBases(ctx, p, emptyNS)
	l.must(err)
	voidSplit := SplitPlan{Namespace: emptyNS, Operation: "split-empty-both", Tenant: "a", Prefix: prefix, Version: 2, Base: b}
	l.must(p.StageSplit(ctx, q, voidSplit, 1))
	l.must(p.AdoptSplit(ctx, voidSplit, 1))
	_, err = p.CloseLifecycleOperation(ctx, emptyNS, voidSplit.Operation, 1)
	l.must(err)
	l.must(soakFinalOracle(ctx, p, q, emptyNS, emptyState))
	var noops int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_partition_rebuilds WHERE namespace=$1 AND noop`, emptyNS).Scan(&noops))
	if noops != 3 {
		t.Fatal("empty-stage proof count")
	}
	emptyWrite("delete-after-noop-pair", []Mutation{{"a", "no-array", 3, "", true}})
	l.must(soakFinalOracle(ctx, p, q, emptyNS, emptyState))
	l.check("empty_array_and_empty_both_stages_use_proven_noop_receipts_then_accept_new_array_writes")
	report["successful_splits"] = 2
	report["final_route_version"] = 3
	report["empty_stage_splits"] = 2
	report["empty_stage_namespace"] = emptyNS
}
