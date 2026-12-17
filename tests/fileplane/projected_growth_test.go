package fileplane

// Populated-data growth, not a metadata-only cardinality probe. All writes use
// the collection writer; ordinary bounded rebuilds control file amplification.
import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func growthRecordID(collection, prefix string, n int) string {
	for i := 0; ; i++ {
		id := fmt.Sprintf("record-%d-%d", n, i)
		if strings.HasPrefix(collectionRouteHash(collection, id), prefix) {
			return id
		}
	}
}

func TestComposeProjectedGrowth(t *testing.T) {
	if os.Getenv("FILEPLANE_PROJECTED_GROWTH") != "1" {
		t.Skip("explicit populated projection qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	p, e := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if e != nil {
		t.Fatal(e)
	}
	defer p.DB.Close()
	q, e := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if e != nil {
		t.Fatal(e)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	prunable := os.Getenv("FILEPLANE_PROJECTED_PRUNING") == "1"
	report := map[string]any{"profile": "projected-populated-growth-v1", "scale_qualified": false, "model_calls": 0, "source_slices": 16, "concurrent_readers": 3, "result_limit": 64, "physical_reclamation": false, "automatic_test_maintenance": true}
	report["background_distribution"] = "same_element_negative_control"
	if prunable {
		report["profile"] = "projected-prunable-growth-v1"
		report["background_distribution"] = "disjoint_string_ranges"
	}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, e = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(e)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	definitions := []StringProjection{
		{jsonprofile.Collection{TenantID: "a", CollectionID: "objects"}, []string{`$["owner"]`, `$["entries"][]["tag"]`, `$["entries"][]["revision"]`}, `$["entries"]`},
		{jsonprofile.Collection{TenantID: "a", CollectionID: "owners"}, []string{`$["key"]`}, ""},
	}
	_, e = p.CreateProjectedCollectionDomain(ctx, ns, []string{"a", "b"}, 1, definitions)
	l.must(e)
	l.must(p.EnableLifecycle(ctx, ns))
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "a", CollectionID: "objects"}, {TenantID: "a", CollectionID: "owners"}, {TenantID: "b", CollectionID: "objects"}}))
	fixed := growthRecordID("objects", "0", -1)
	owner := growthRecordID("owners", "0", -2)
	objectBody := func(active bool, revision int) string {
		tag := "target"
		if !active {
			tag = "off"
		}
		return fmt.Sprintf(` {"owner":"shared","entries":[{"tag":%q,"revision":"1"},{"tag":%q,"revision":"1"}],"generation":%d}`+"\n", tag, tag, revision)
	}
	ownerBody := func(revision int) string { return fmt.Sprintf(`{"key":"shared","generation":%d}`, revision) }
	dirty := map[string]bool{}
	serial := 0
	writes := 0
	rebuilds := 0
	write := func(ms []CollectionMutation) {
		serial++
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		op := fmt.Sprintf("growth-write-%d", serial)
		_, e = p.WriteCollection(ctx, CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}, 1)
		l.must(e)
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
		for _, m := range ms {
			dirty[routeSlice(m.Tenant, collectionRouteHash(m.Collection, m.ID)[:1])] = true
		}
		writes += len(ms)
	}
	rebuild := func() {
		var slices []string
		for slice := range dirty {
			slices = append(slices, slice)
		}
		sort.Strings(slices)
		for _, slice := range slices {
			serial++
			base, e := soakBases(ctx, p, ns)
			l.must(e)
			op := fmt.Sprintf("growth-rebuild-%d", serial)
			m := SliceMaintenancePlan{ns, op, slice, base}
			l.must(p.StageSliceRebuild(ctx, q, m, 1))
			l.must(p.AdoptSliceRebuild(ctx, m, 1))
			_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
			l.must(e)
			rebuilds++
		}
		dirty = map[string]bool{}
	}
	write([]CollectionMutation{{Tenant: "a", Collection: "objects", ID: fixed, Revision: 1, Body: objectBody(true, 1)}, {Tenant: "a", Collection: "owners", ID: owner, Revision: 1, Body: ownerBody(1)}, {Tenant: "b", Collection: "objects", ID: fixed, Revision: 1, Body: objectBody(true, 1)}})
	rebuild()
	var relation CollectionRelation
	settle := func() RelationalContext {
		worker, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- p.RunCollectionProfiler(worker, q, ns, 25*time.Millisecond, func(err error) {
				t.Logf("GROWTH_PROFILE_ERROR %v", err)
			})
		}()
		defer func() { stop(); <-done }()
		deadline := time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			var pending, refused int
			l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')+(SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1),(SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused')+(SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='refused')`, ns).Scan(&pending, &refused))
			if pending == 0 && refused == 0 {
				field := func(col, path string) string {
					page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "a", Collections: []string{col}, Limit: 16})
					l.must(e)
					for _, f := range page.Fields {
						if f.Field.Path == path {
							return f.Field.ID
						}
					}
					t.Fatal("missing catalog field", col, path)
					return ""
				}
				if relation.ID == "" {
					relation = CollectionRelation{ID: "declared-owner", Left: "objects", Right: "owners", LeftField: field("objects", `$["owner"]`), RightField: field("owners", `$["key"]`)}
				}
				c, e := p.ReadRelationalContext(ctx, ns, "a", relation)
				if e == nil {
					return c
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("growth catalog readiness deadline")
		return RelationalContext{}
	}
	proposal := func(c RelationalContext, result string) CollectionQueryProposal {
		ids := map[string]string{}
		for _, f := range c.Fields["objects"] {
			ids[f.Path] = f.ID
		}
		return CollectionQueryProposal{Status: "ready", Relation: relation.ID, Result: result, Predicates: []CollectionPredicate{{ids[`$["entries"][]["tag"]`], "target"}, {ids[`$["entries"][]["revision"]`], "1"}}}
	}
	check := func(out CollectionQueryResult, result string, active bool, revision int) error {
		if out.CoverageStats != nil || out.CoverageMethod != "publication-proof" {
			return fmt.Errorf("coverage data scan on enrolled domain")
		}
		if !out.Complete {
			return fmt.Errorf("incomplete answer")
		}
		if strings.HasSuffix(result, "_count") {
			want := int64(0)
			if active {
				want = 1
			}
			if out.Count == nil || *out.Count != want {
				return fmt.Errorf("count oracle: %+v want %d", out.Count, want)
			}
			return nil
		}
		if !active {
			if len(out.Records) != 0 || out.HydrationStats != nil {
				return fmt.Errorf("empty selection hydrated raw")
			}
			return nil
		}
		id, body := fixed, objectBody(true, revision)
		if result == "right_records" {
			id, body = owner, ownerBody(revision)
		}
		if len(out.Records) != 1 || out.Records[0].ID != id || out.Records[0].Body != body || out.HydrationStats == nil {
			return fmt.Errorf("raw oracle mismatch for %s revision %d", result, revision)
		}
		return nil
	}
	var growth []map[string]any
	seeded := 0
	baselineHydration := int64(0)
	for _, size := range []int{512, 2048, 8192} {
		batches := 0
		batchSize, blocks := 1024, 32
		if prunable {
			batchSize, blocks = 256, 48
		}
		for seeded < size {
			var ms []CollectionMutation
			for n := seeded; n < min(seeded+batchSize, size); n++ {
				prefix := fmt.Sprintf("%x", n%15+1)
				id := growthRecordID("objects", prefix, n)
				var pad strings.Builder
				for j := 0; j < blocks; j++ {
					fmt.Fprintf(&pad, "%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%d", n, j))))
				}
				body := `{"owner":"shared","entries":[{"tag":"target","revision":"0"},{"tag":"other","revision":"1"}],"unselected_payload":"` + pad.String() + `"}`
				if prunable {
					body = strings.Replace(body, `"tag":"target"`, `"tag":"other"`, 1)
					body = strings.Replace(body, `"owner":"shared"`, `"owner":"`+pad.String()+`"`, 1)
					// Keep the selected projection wide, but avoid duplicating its
					// payload in the unselected field. Profiling's raw SQL response
					// also has an independent 2-MiB page limit; do not raise it.
					body = strings.Replace(body, `"unselected_payload":"`+pad.String()+`"`, `"unselected_payload":"`+pad.String()[:256]+`"`, 1)
				}
				ms = append(ms, CollectionMutation{Tenant: "a", Collection: "objects", ID: id, Revision: 1, Body: body})
			}
			write(ms)
			seeded += len(ms)
			batches++
			if batches%2 == 0 {
				rebuild()
			}
		}
		if len(dirty) > 0 {
			rebuild()
		}
		c := settle()
		var queries []map[string]any
		for _, result := range []string{"left_count", "right_count", "left_records", "right_records"} {
			reader := fmt.Sprintf("growth-%d-%s", size, result)
			at := time.Now()
			a, e := p.PrepareCollectionQuery(ctx, ns, "a", reader, c.View, relation, proposal(c, result))
			l.must(e)
			prepareMS := time.Since(at).Milliseconds()
			out, e := p.ExecuteCollectionQuery(ctx, q, a)
			l.must(e)
			l.must(check(out, result, true, 1))
			totalMS := time.Since(at).Milliseconds()
			if a.Pruning == nil {
				t.Fatal("missing pruning evidence")
			}
			if prunable && (a.Pruning.LeftSlices != 1 || a.Pruning.SkippedSlices != 15 || a.InputFiles != 1) {
				t.Fatal("disjoint ranges did not prune", a.Pruning)
			}
			if !prunable && a.Pruning.LeftSlices != 16 {
				t.Fatal("same-element negative control incorrectly pruned", a.Pruning)
			}
			// Same immutable snapshot, with all original slice predicates. Trino may
			// already prune these files natively: measure, do not claim extra savings.
			unprunedRefused := a.Pruning.ExaminedFiles > 32 || a.Pruning.ExaminedBytes > 8<<20
			if prunable && size == 8192 && !unprunedRefused {
				t.Fatal("wide projection fixture did not cross the original full-inventory budget", a.Pruning)
			}
			var baselineStats *trino.Stats
			if !unprunedRefused {
				var allSlices []string
				for _, digit := range "0123456789abcdef" {
					allSlices = append(allSlices, routeSlice("a", string(digit)))
				}
				baselineSQL, _, _, e := projectedRelationalSQL(ns, "a", a.pair, allSlices, c, proposal(c, result), definitions[0], definitions[1])
				l.must(e)
				baseline, e := q.Query(ctx, baselineSQL)
				l.must(e)
				baselineStats = &baseline.Stats
				if len(baseline.Rows) != 1 || len(baseline.Rows[0]) != 1 {
					t.Fatal("unpruned oracle shape")
				}
				if strings.HasSuffix(result, "_count") {
					if string(baseline.Rows[0][0]) != "1" {
						t.Fatal("unpruned count oracle")
					}
				} else {
					var id string
					l.must(json.Unmarshal(baseline.Rows[0][0], &id))
					if id != out.Records[0].ID {
						t.Fatal("pruning lost or introduced ID")
					}
				}
			}
			l.must(p.ReleasePin(ctx, ns, reader))
			if result == "left_records" {
				if baselineHydration == 0 {
					baselineHydration = out.HydrationBytes
				}
				if out.HydrationFiles != 1 || out.HydrationBytes != baselineHydration {
					t.Fatal("unrelated growth expanded raw hydration", out.HydrationFiles, out.HydrationBytes, baselineHydration)
				}
			}
			queries = append(queries, map[string]any{"result": result, "prepare_ms": prepareMS, "total_ms": totalMS, "input_files": a.InputFiles, "input_bytes": a.InputBytes, "inventory_opens": a.InventoryOpens, "inventory_bytes": a.InventoryBytes, "pruning": a.Pruning, "unpruned_admission_refused": unprunedRefused, "unpruned_native_stats": baselineStats, "result_evidence": out})
		}
		// Record actual populated raw footprint without relaxing query admission.
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		var rawBytes int64
		rawFiles := 0
		for _, digit := range "0123456789abcdef" {
			inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "growth-inventory", routeSlice("a", string(digit)), base}, "raw")
			l.must(e)
			rawBytes += inv.FileBytes
			rawFiles += inv.Data + inv.Deletes
		}
		// Never persist fixture bodies in reports; keep results as checks + stats.
		for _, entry := range queries {
			out := entry["result_evidence"].(CollectionQueryResult)
			entry["stats"] = out.Stats
			entry["coverage_stats"] = out.CoverageStats
			entry["coverage_method"] = out.CoverageMethod
			entry["hydration_stats"] = out.HydrationStats
			entry["hydration_files"] = out.HydrationFiles
			entry["hydration_bytes"] = out.HydrationBytes
			delete(entry, "result_evidence")
		}
		growth = append(growth, map[string]any{"background_records": size, "raw_file_bytes": rawBytes, "raw_files": rawFiles, "queries": queries})
		report["growth"] = growth
		t.Logf("GROWTH_PROGRESS background=%d raw_bytes=%d fixed_hydration_bytes=%d", size, rawBytes, baselineHydration)
	}
	l.check("8192_populated_background_records_keep_selected_raw_hydration_in_one_unchanged_file")
	if prunable {
		// A previously excluded slice can acquire a match. Old pins must remain
		// correct; new plans must include it, and equality deletes must remove it.
		c := settle()
		old, e := p.PrepareCollectionQuery(ctx, ns, "a", "before-new-match", c.View, relation, proposal(c, "left_count"))
		l.must(e)
		moved := growthRecordID("objects", "1", 0)
		write([]CollectionMutation{{Tenant: "a", Collection: "objects", ID: moved, Revision: 2, Body: objectBody(true, 1)}})
		out, e := p.ExecuteCollectionQuery(ctx, q, old)
		l.must(e)
		l.must(check(out, "left_count", true, 1))
		l.must(p.ReleasePin(ctx, ns, "before-new-match"))
		assertCount := func(reader string, want int64) {
			c := settle()
			a, e := p.PrepareCollectionQuery(ctx, ns, "a", reader, c.View, relation, proposal(c, "left_count"))
			l.must(e)
			out, e := p.ExecuteCollectionQuery(ctx, q, a)
			l.must(e)
			if !out.Complete || out.Count == nil || *out.Count != want {
				t.Fatal("new-match/delete pruning oracle", out, want)
			}
			l.must(p.ReleasePin(ctx, ns, reader))
		}
		assertCount("new-match", 2)
		write([]CollectionMutation{{Tenant: "a", Collection: "objects", ID: moved, Revision: 3, Delete: true}})
		assertCount("deleted-match", 1)
		rebuild()
		assertCount("rebuilt-match", 1)
		l.check("new_matches_in_previously_pruned_slices_and_equality_deletes_preserve_old_and_new_snapshot_answers")
	}
	// Three concurrent readers pin the old catalog/snapshot while mutations run.
	// Bounded maintenance runs between rounds. The oracle is generation-based,
	// not reconstructed by the query being tested.
	type readObservation struct {
		Result     string
		ElapsedMS  int64
		Start, End time.Time
		Err        error
	}
	var concurrent []map[string]any
	overlaps := 0
	active := true
	revision := 1
	for round := 0; round < 6; round++ {
		c := settle()
		plans := make([]*PreparedCollectionQuery, 3)
		results := []string{"left_records", "right_records", "left_count"}
		for i, result := range results {
			plans[i], e = p.PrepareCollectionQuery(ctx, ns, "a", fmt.Sprintf("concurrent-%d-%d", round, i), c.View, relation, proposal(c, result))
			l.must(e)
		}
		start := make(chan struct{})
		done := make(chan readObservation, 3)
		oldActive, oldRevision := active, revision
		for i, a := range plans {
			go func(a *PreparedCollectionQuery, result string) {
				<-start
				at := time.Now()
				out, err := p.ExecuteCollectionQuery(ctx, q, a)
				if err == nil {
					err = check(out, result, oldActive, oldRevision)
				}
				if err == nil {
					err = p.ReleasePin(ctx, ns, a.reader)
				}
				done <- readObservation{result, time.Since(at).Milliseconds(), at, time.Now(), err}
			}(a, results[i])
		}
		close(start)
		writeStart := time.Now()
		revision++
		active = !active
		body := objectBody(active, revision)
		deleted := round == 3
		if deleted {
			body = ""
			active = false
		}
		write([]CollectionMutation{{Tenant: "a", Collection: "objects", ID: fixed, Revision: int64(revision), Body: body, Delete: deleted}, {Tenant: "a", Collection: "owners", ID: owner, Revision: int64(revision), Body: ownerBody(revision)}})
		writeEnd := time.Now()
		var readErr error
		for range plans {
			r := <-done
			if r.Err != nil && readErr == nil {
				readErr = r.Err
			}
			overlap := r.Start.Before(writeEnd) && r.End.After(writeStart)
			if overlap {
				overlaps++
			}
			concurrent = append(concurrent, map[string]any{"round": round, "result": r.Result, "read_ms": r.ElapsedMS, "write_ms": writeEnd.Sub(writeStart).Milliseconds(), "client_interval_overlap": overlap})
		}
		report["concurrent"] = concurrent
		l.must(readErr)
		rebuild()
	}
	if overlaps == 0 {
		t.Fatal("no concurrent reader/write intervals")
	}
	c := settle()
	a, e := p.PrepareCollectionQuery(ctx, ns, "a", "final", c.View, relation, proposal(c, "left_count"))
	l.must(e)
	out, e := p.ExecuteCollectionQuery(ctx, q, a)
	l.must(e)
	l.must(check(out, "left_count", active, revision))
	l.must(p.ReleasePin(ctx, ns, "final"))
	// Independent post-workload audit, not part of measured query execution.
	auditProjectionCoverage(l, ns)
	var counters, staged, pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_projection_coverage WHERE namespace=$1),(SELECT count(*) FROM qualification.file_projection_outcomes WHERE namespace=$1),(SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1)`, ns).Scan(&counters, &staged, &pins))
	if counters != 2 || staged != 0 || pins != 0 {
		t.Fatal("coverage state accumulated or is missing", counters, staged, pins)
	}
	report["coverage_state"] = map[string]any{"current_counter_rows": counters, "remaining_staged_operations": staged, "remaining_reader_pins": pins, "independent_post_workload_scan_audit": true}
	report["concurrent"] = concurrent
	report["overlapping_client_intervals"] = overlaps
	report["writes"] = writes
	report["partition_rebuilds"] = rebuilds
	l.check("concurrent_pinned_counts_and_raw_joins_remain_exact_during_both_side_replace_delete_with_rebuild_between_rounds")
	l.check("coverage_counters_match_actual_rows_and_terminal_evidence_does_not_accumulate")
}
