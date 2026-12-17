package fileplane

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Interleave actual acknowledged collection mutations with a private repair.
// No timing race or throughput assumption is needed to reach the conflict.
func qualifyOptimisticIngest(l *live) {
	for _, split := range []bool{false, true} {
		qualifyOptimisticIngestCase(l, split)
	}
}

func qualifyOptimisticIngestCase(l *live, split bool) {
	p, ctx := l.p, l.ctx
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	scope := jsonprofile.Collection{TenantID: "online", CollectionID: "objects"}
	_, err := p.CreateProjectedCollectionDomain(ctx, ns, []string{scope.TenantID}, 1, []StringProjection{{Scope: scope, Paths: []string{`$["entries"][]["tag"]`}, Array: `$["entries"]`}})
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{scope}))
	var target, other, gone string
	for i := 0; i < 10000 && (target == "" || other == "" || gone == ""); i++ {
		id := fmt.Sprintf("record-%d", i)
		switch collectionRouteHash(scope.CollectionID, id)[:1] {
		case "0":
			if target == "" {
				target = id
			}
		case "f":
			if other == "" {
				other = id
			} else if gone == "" {
				gone = id
			}
		}
	}
	if target == "" || other == "" || gone == "" {
		l.t.Fatal("missing fixture routes")
	}
	mutation := func(id string, revision int64, body string) CollectionMutation {
		return CollectionMutation{Tenant: scope.TenantID, Collection: scope.CollectionID, ID: id, Revision: revision, Body: body}
	}
	original := ` {"entries":[{"tag":"old"},{"tag":"old"}],"value":1}` + "\n"
	latest := ` {"entries":[{"tag":"new"}],"value":2}` + "\n"
	seed := []CollectionMutation{mutation(target, 1, original), mutation(other, 1, original), mutation(gone, 1, original)}
	expected := map[string]bool{target: true, other: true}
	if split {
		// Exact row-pressure split, still comfortably inside the unchanged input
		// budget. Do not fake a size statistic or raise a repair limit.
		for i := 0; len(seed) < 1026; i++ {
			id := fmt.Sprintf("extra-%d", i)
			if collectionRouteHash(scope.CollectionID, id)[:1] == "0" {
				seed = append(seed, mutation(id, 1, latest))
				expected[id] = true
			}
		}
	}
	l.must(loadWrite(ctx, p, ns, "seed-online", seed))
	for revision := int64(2); revision <= 3; revision++ {
		l.must(loadWrite(ctx, p, ns, fmt.Sprintf("target-%d", revision), []CollectionMutation{mutation(target, revision, fmt.Sprintf(`{"entries":[{"tag":"target"}],"value":%d}`, revision))}))
	}
	key := jsonprofile.RecordKey{Collection: scope, RecordID: other}
	_, err = p.PinCollectionRecord(ctx, ns, "old-other", key)
	l.must(err)
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	if split {
		_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET packings=4 WHERE namespace=$1 AND slice=$2`, ns, routeSlice(scope.TenantID, "0"))
		l.must(err)
	}
	var worked, reserved bool
	for i := 0; i < 17 && !reserved; i++ {
		worked, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{})
		l.must(err)
		if !worked {
			l.t.Fatal("repair not reserved")
		}
		l.must(p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_rebuilds WHERE namespace=$1)`, ns).Scan(&reserved))
	}
	if !reserved {
		l.t.Fatal("bounded reservation search exhausted")
	}
	var data []byte
	var token int64
	l.must(p.DB.QueryRowContext(ctx, `SELECT plan,token FROM qualification.file_ingest_rebuilds WHERE namespace=$1`, ns).Scan(&data, &token))
	var first migrationRebuild
	l.must(json.Unmarshal(data, &first))
	if !first.Optimistic || (first.Split != nil) != split || first.Plan.Slice != routeSlice(scope.TenantID, "0") {
		l.t.Fatal("wrong reservation", first)
	}
	// Bypass preflight deliberately: the transaction's own admission check must
	// reject the selected slice, including mixed batches and logical-only writes.
	for _, ms := range [][]CollectionMutation{
		{mutation(target, 4, latest)},
		{mutation(other, 2, latest), mutation(target, 4, latest)},
		{mutation(target, 3, `{"entries":[{"tag":"target"}],"value":3}`)},
	} {
		_, err = p.admitCollection(ctx, CollectionPlan{ns, "bypass-preflight", first.Plan.Base, ms}, 1)
		if !errors.Is(err, ErrIngestBackpressure) {
			l.t.Fatal("reservation bypass", err)
		}
	}
	l.check("optimistic_slice_reservation_blocks_same_slice_and_mixed_batches_inside_admission")

	// A nonterminal attempt cannot be abandoned, even if another writer commits.
	ready, replaced, err := p.fenceOptimisticIngest(ctx, first, token)
	if ready || replaced || !errors.Is(err, ErrMigrationUncertain) {
		l.t.Fatal("unprepared attempt released protection", ready, replaced, err)
	}
	deleted := mutation(gone, 2, "")
	deleted.Delete = true
	concurrent := []CollectionMutation{mutation(other, 2, latest), deleted}
	_, err = p.admitCollection(ctx, CollectionPlan{ns, "concurrent-other", first.Plan.Base, concurrent}, 1)
	l.must(err)
	ready, replaced, err = p.fenceOptimisticIngest(ctx, first, token)
	if ready || replaced || !errors.Is(err, ErrMigrationUncertain) {
		l.t.Fatal("nonterminal maintenance fenced an admitted writer", err)
	}
	l.check("optimistic_publication_never_abandons_unresolved_statement")
	stop := errors.New("stop after engine statement and concurrent acknowledged write")
	queries := 0
	_, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{Query: func(stage, step string) error {
		queries++
		if stage != "raw" || step != "clear" {
			l.t.Fatal("unexpected first repair statement", stage, step)
		}
		l.must(loadWrite(ctx, p, ns, "concurrent-other", concurrent))
		return stop
	}})
	if !errors.Is(err, stop) || queries != 1 {
		l.t.Fatal("online interleaving not reached", queries, err)
	}
	l.check("unrelated_replacement_and_delete_publish_while_repair_statement_is_in_flight")
	current, err := soakBases(ctx, p, ns)
	l.must(err)
	if current["raw"] == first.Plan.Base["raw"] || current["items"] == first.Plan.Base["items"] {
		l.t.Fatal("concurrent pair did not advance")
	}
	// Another writer is admitted just before terminal repair tries to publish.
	// Repair must close new admission without preventing this writer finishing.
	pendingPlan := CollectionPlan{ns, "drain-existing", current, []CollectionMutation{mutation(other, 3, latest)}}
	_, err = p.admitCollection(ctx, pendingPlan, 1)
	l.must(err)
	worked, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{})
	l.must(err)
	if worked {
		l.t.Fatal("terminal repair did not yield to admitted writer")
	}
	var draining bool
	l.must(p.DB.QueryRowContext(ctx, `SELECT draining FROM qualification.file_ingest_rebuilds WHERE namespace=$1`, ns).Scan(&draining))
	if !draining {
		l.t.Fatal("repair left admission open to starvation")
	}
	_, err = p.admitCollection(ctx, CollectionPlan{ns, "drain-new", current, []CollectionMutation{mutation(other, 4, original)}}, 1)
	if !errors.Is(err, ErrIngestBackpressure) {
		l.t.Fatal("new admission bypassed drain", err)
	}
	receipt, err := p.WriteCollection(ctx, pendingPlan, 1)
	l.must(err)
	if receipt.PhysicalChanges != 0 {
		l.t.Fatal("logical-only drain writer rewrote data")
	}
	l.check("terminal_repair_durably_closes_new_admission_but_existing_writer_finishes_without_starvation")
	// Recovery reconciles the completed-but-unrecorded query. It must replace
	// the stale attempt, NOT publish its old pair over the acknowledged write.
	worked, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{})
	l.must(err)
	if !worked {
		l.t.Fatal("conflicting attempt not replaced")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT plan,token FROM qualification.file_ingest_rebuilds WHERE namespace=$1`, ns).Scan(&data, &token))
	var second migrationRebuild
	l.must(json.Unmarshal(data, &second))
	if second.Optimistic || second.Plan.Operation == first.Plan.Operation || second.Plan.Base["raw"] != current["raw"] || second.Plan.Base["items"] != current["items"] {
		l.t.Fatal("retry not bound exclusively to latest pair", second)
	}
	var abandoned, conflicts, pins, published int
	l.must(p.DB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM qualification.file_ingest_abandoned WHERE namespace=$1),
 optimistic_conflicts,
 (SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=ANY($2::text[])),
 (SELECT count(*) FROM qualification.file_maintenance_publications WHERE namespace=$1 AND operation=$3)
 FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns, []string{first.Plan.Operation, second.Plan.Operation}, first.Plan.Operation).Scan(&abandoned, &conflicts, &pins, &published))
	if abandoned != 1 || conflicts != 1 || pins != 1 || published != 0 {
		l.t.Fatal("non-atomic retry protection", abandoned, conflicts, pins, published)
	}
	_, err = p.WriteCollection(ctx, CollectionPlan{ns, "exclusive-blocked", current, []CollectionMutation{mutation(other, 3, original)}}, 1)
	if !errors.Is(err, ErrIngestBackpressure) {
		l.t.Fatal("exclusive fallback not bounded", err)
	}
	if _, _, err = p.fenceOptimisticIngest(ctx, first, token); err == nil {
		l.t.Fatal("retired operation reused replacement token")
	}
	digest, err := first.Plan.maintenance().digest()
	l.must(err)
	if err = p.intent(ctx, Plan{Namespace: ns, Operation: first.Plan.Operation, Base: first.Plan.Base}, "raw", first.Epoch, digest); err == nil {
		l.t.Fatal("closed stale intent reopened")
	}
	l.check("terminal_conflict_atomically_swaps_pin_and_fences_one_exclusive_retry_without_stale_publication")
	// Fail after publication; restart must find the receipt and only clean up.
	_, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{Published: func() error { return stop }})
	if !errors.Is(err, stop) {
		l.t.Fatal("fallback publication recovery hook", err)
	}
	_, err = p.ingestMaintenanceStep(ctx, l.q, ns, ingestHooks{Query: func(string, string) error {
		l.t.Fatal("published fallback replayed engine work")
		return stop
	}})
	l.must(err)
	// Exact original raw bytes and relational array rows, not merely row counts.
	for _, reader := range []string{"old-other", "new-other"} {
		want := original
		if reader == "new-other" {
			_, err = p.PinCollectionRecord(ctx, ns, reader, key)
			l.must(err)
			want = latest
		}
		got, err := p.ReadCollectionRecord(ctx, l.q, ns, reader, key)
		l.must(err)
		if got.Body != want {
			l.t.Fatal("raw bytes lost across repair", reader, got)
		}
		l.must(p.ReleasePin(ctx, ns, reader))
	}
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	for _, stage := range []string{"raw", "items"} {
		meta, _, err := p.maintenanceMetadata(ctx, base[stage])
		l.must(err)
		where := ""
		if stage == "items" {
			where = " WHERE ordinal>=0"
		}
		result, err := l.q.Query(ctx, fmt.Sprintf("SELECT id FROM lake.%s.%s FOR VERSION AS OF %d%s ORDER BY id", ns, stage, meta.CurrentSnapshot().SnapshotID, where))
		l.must(err)
		if len(result.Rows) != len(expected) {
			l.t.Fatal("replacement/delete resurrected rows", stage, result.Rows)
		}
		ids := map[string]bool{}
		for _, row := range result.Rows {
			var id string
			l.must(json.Unmarshal(row[0], &id))
			ids[id] = true
		}
		for id := range expected {
			if !ids[id] {
				l.t.Fatal("missing exact identity", stage, id)
			}
		}
	}
	l.check(fmt.Sprintf("exclusive_retry_recovery_preserves_concurrent_replace_delete_arrays_and_pinned_original_raw_bytes_split_%t", split))
}
