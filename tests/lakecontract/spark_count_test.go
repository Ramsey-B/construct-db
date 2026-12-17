package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func TestLakeSparkCountPublisher(t *testing.T) {
	endpoint := os.Getenv("LAKE_SPARK_TEST_URL")
	if os.Getenv("LAKE_INTEGRATION") != "1" || endpoint == "" {
		t.Skip("private Spark preparation and local bucket required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	warehouse, control, store, _, collection := queueFixture(t)
	store, err := store.WithSparkPreparation(endpoint, os.Getenv("COLLECTION_SPARK_PREPARATION_TOKEN"))
	if err != nil {
		t.Fatal(err)
	}
	store = projectionPublisherFixture(t, store, lakeTestBucketOrigin())
	a, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	startQueueWorker(t, a)
	open := recordOpener(warehouse)
	load := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	lake, err := lakerecords.NewFieldValueLake(open, "lake", "fieldvalue", "occurrences_v1", 16)
	if err != nil {
		t.Fatal(err)
	}
	if err = lake.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	worker, err := lakerecords.NewFieldValueWorker(a, reader, lake, load, "occurrences_v1", true)
	if err != nil {
		t.Fatal(err)
	}
	index, err := lakerecords.NewFieldValueLakeReader(a, open, load)
	if err != nil {
		t.Fatal(err)
	}
	cfg := lakerecords.MaintenanceCommandConfig{
		Binary: os.Getenv("LAKE_MAINTENANCE_BINARY"), Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse, Namespace: "fieldvalue",
		Env: []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(), "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(),
			"LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey()}}
	replace, err := lakerecords.NewBulkReplaceCommand(cfg)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := lakerecords.NewCountSummaryProjectionLake(a, open, load, replace, "lake", "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	owned, err := lakerecords.NewOwnedMembershipCommand(cfg)
	if err != nil {
		t.Fatal(err)
	}
	membership, err := lakerecords.NewMembershipProjectionLake(a, open, load, owned, "lake", "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	reclaimer, err := lakerecords.NewMaintenanceCommand(cfg, load)
	if err != nil {
		t.Fatal(err)
	}
	defer reclaimer.Close()
	newPublisher := func() *lakerecords.CountSummaryProjectionWorker {
		t.Helper()
		counts, err := lakerecords.NewCountSummaryProjectionWorker(a, index, sink, filepath.Join(t.TempDir(), "counts"),
			lakerecords.MembershipProjectionBuildOptions{MemoryMiB: 128, SpillMiB: 256, Threads: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err = counts.EnableRangePublication(ctx, membership); err != nil {
			t.Fatal(err)
		}
		counts.EnableRangeCleanup(reclaimer)
		return counts
	}
	counts := newPublisher()
	var duringRead func()
	var deltas, reconciled int
	var afterNative func()
	ctx = lakerecords.WithFieldValuePhaseObserver(ctx, func(e lakerecords.FieldValuePhaseEvent) {
		if e.Phase == "count_ranges_delta" && e.Success {
			deltas++
		}
		if e.Phase == "count_ranges_reconcile" && e.Success {
			reconciled++
		}
		if e.Phase == "count_ranges_members" && e.Success && afterNative != nil {
			f := afterNative
			afterNative = nil
			f()
		}
	})
	tenant := collection.TenantID
	scope := fieldvalue.Scope{Tenant: tenant, Namespace: warehouse, Collection: collection.CollectionID}
	write := func(data map[string]string, revisions map[string]int64) {
		t.Helper()
		var writes []lakerecords.Write
		for id, raw := range data {
			key := jsonprofile.RecordKey{Collection: collection, RecordID: id}
			writes = append(writes, lakerecords.Write{Key: key, OperationID: issueOperation(t, a, key), Raw: []byte(raw), Delete: raw == ""})
		}
		if _, err := a.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
		for _, w := range writes {
			waitReceipt(t, a, w, revisions[w.Key.RecordID])
		}
		for i := 0; i < 4; i++ {
			worked, err := worker.Step(ctx)
			if err != nil {
				t.Fatal("occurrence step", err)
			}
			if !worked {
				return
			}
		}
		t.Fatal("occurrences did not drain")
	}
	type pair struct {
		Values, Members lakerecords.BulkRegistrationFile
	}
	type generation struct {
		members lakerecords.MembershipProjectionCut
		ranges  map[int]pair
		occ     lakerecords.FieldValueCut
		counts  lakerecords.CountSummaryProjectionCut
	}
	readRanges := func() map[int]pair {
		t.Helper()
		var wire []byte
		var manifest struct {
			Collections map[string]struct{ Ranges map[int]pair }
		}
		if err = control.QueryRowContext(ctx, "SELECT manifest FROM lake_admission.digest_range_manifests WHERE namespace=$1 AND tenant=$2", warehouse, tenant).Scan(&wire); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(wire, &manifest); err != nil {
			t.Fatal(err)
		}
		return manifest.Collections[collection.CollectionID].Ranges
	}
	publish := func() generation {
		t.Helper()
		if ok, err := counts.Step(ctx); err != nil || !ok {
			t.Fatal("publisher", ok, err)
		}
		occ, err := a.CaptureFieldValueCut(ctx, scope, load)
		if err != nil {
			t.Fatal(err)
		}
		cut, err := a.CaptureCountSummaryProjectionCut(ctx, tenant, load)
		if err != nil {
			t.Fatal(err)
		}
		member, err := a.CaptureMembershipProjectionCut(ctx, tenant, load)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := a.ReleaseMembershipProjectionCut(context.Background(), member); err != nil {
				t.Error(err)
			}
			if err := a.ReleaseCountSummaryProjectionCut(context.Background(), cut); err != nil {
				t.Error(err)
			}
			if err := a.ReleaseFieldValueCut(context.Background(), occ); err != nil {
				t.Error(err)
			}
		})
		return generation{member, readRanges(), occ, cut}
	}
	check := func(g generation) {
		t.Helper()
		err := a.UseFieldValueCut(ctx, g.occ, func(ctx context.Context, occ lakerecords.TableSnapshot) error {
			return a.UseMembershipProjectionCut(ctx, g.members, func(ctx context.Context, member lakerecords.TableSnapshot) error {
				return a.UseCountSummaryProjectionCut(ctx, g.counts, func(ctx context.Context, values, fields lakerecords.TableSnapshot) error {
					if duringRead != nil {
						fn := duringRead
						duringRead = nil
						fn()
					}
					db, err := open(ctx)
					if err != nil {
						return err
					}
					defer db.Close()
					var valueDiff, fieldDiff, memberDiff, total int64
					err = db.QueryRowContext(ctx, `WITH raw AS (
                    SELECT * FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=?
                ), expected AS (
                    SELECT field_id,value_type,value_digest,count(distinct record_id) m,sum(occurrence_count) n,known_noise
                    FROM raw GROUP BY field_id,value_type,value_digest,known_noise
                ), widths AS (
                    SELECT field_id,value_type,record_id,count(distinct value_digest) width
                    FROM raw GROUP BY field_id,value_type,record_id
                ), expected_fields AS (
                    SELECT field_id,value_type,parents,occurrences,memberships,num_values,duplicates,multiplicity,widest
                    FROM (SELECT field_id,value_type,count(*) parents,max(width) widest FROM widths GROUP BY ALL)
                    JOIN (SELECT field_id,value_type,sum(n) occurrences,sum(m) memberships,count(*) num_values,
                                 count(*) FILTER (WHERE m>1) duplicates,max(m) multiplicity FROM expected GROUP BY ALL)
                    USING (field_id,value_type)
                ), want_members AS (SELECT field_id,value_type,value_digest FROM expected),
 actual_members AS (SELECT field_id,value_type,value_digest FROM iceberg_scan(?,snapshot_from_id:=?)),
 actual AS (SELECT field_id,value_type,value_digest,memberships,occurrences,known_noise
                    FROM iceberg_scan(?,snapshot_from_id:=?)),
                actual_fields AS (SELECT field_id,value_type,keyed_records,occurrences,memberships,distinct_values,
                    duplicate_values,max_multiplicity,max_values_per_record FROM iceberg_scan(?,snapshot_from_id:=?))
                SELECT (SELECT count(*) FROM ((FROM expected EXCEPT ALL FROM actual) UNION ALL (FROM actual EXCEPT ALL FROM expected))),
                       (SELECT count(*) FROM ((FROM expected_fields EXCEPT ALL FROM actual_fields) UNION ALL (FROM actual_fields EXCEPT ALL FROM expected_fields))),
                       (SELECT count(*) FROM ((FROM want_members EXCEPT ALL FROM actual_members) UNION ALL (FROM actual_members EXCEPT ALL FROM want_members))),
 (SELECT count(*) FROM expected)`,
						occ.MetadataLocation, occ.SnapshotID, tenant, warehouse, collection.CollectionID,
						member.MetadataLocation, member.SnapshotID, values.MetadataLocation, values.SnapshotID, fields.MetadataLocation, fields.SnapshotID).Scan(&valueDiff, &fieldDiff, &memberDiff, &total)
					if memberDiff != 0 {
						t.Errorf("unexpected membership difference %d", memberDiff)
					}
					if err == nil && (valueDiff != 0 || fieldDiff != 0 || total == 0) {
						t.Errorf("expected %d values, differences in %d values and %d fields", total, valueDiff, fieldDiff)
					}
					return err
				})
			})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	initial := map[string]string{"a": `{"ids":["x","y","x"],"label":"red"}`, "b": `{"ids":["x","z"]}`, "c": `{"ids":["z"]}`}
	revisions := map[string]int64{"a": 1, "b": 1, "c": 1}
	for i := 0; i < 24; i++ {
		id := fmt.Sprintf("stable-%d", i)
		initial[id] = fmt.Sprintf(`{"ids":[%q]}`, id)
		revisions[id] = 1
	}
	write(initial, revisions)
	old := publish()
	check(old)
	write(map[string]string{"a": `{"ids":["z","z"],"label":"blue"}`, "b": "", "d": `{"ids":["v"]}`}, map[string]int64{"a": 2, "b": 2, "d": 1})
	if _, err = a.CountSummaryProjection(ctx, tenant); err == nil {
		t.Fatal("stale projection exposed")
	}
	current := publish()
	check(current)
	reused := 0
	for id, p := range old.ranges {
		if current.ranges[id] == p {
			reused++
		}
	}
	if reused == 0 || reused == len(old.ranges) || deltas != 1 {
		t.Fatalf("reused %d of %d ranges with %d deltas", reused, len(old.ranges), deltas)
	}
	t.Logf("RANGES_EXACT retained=%d prior=%d", reused, len(old.ranges))
	// Skip an intermediate publication. The last change list alone cannot
	// describe both writes, so reusing the cached base would lose record c.
	write(map[string]string{"c": `{"ids":["u","u","w"]}`}, map[string]int64{"c": 2})
	write(map[string]string{"d": `{"ids":["v","w"]}`}, map[string]int64{"d": 2})
	prior := publish()
	check(prior)
	check(current)
	check(old)
	if deltas != 1 {
		t.Fatal("unproven delta after skipped generation")
	}
	// Simulate losing the reusable proof with all three native heads
	// still present. Leave every file, descriptor and work item intact.
	result, err := control.ExecContext(ctx, "DELETE FROM lake_admission.digest_range_manifests WHERE namespace=$1 AND tenant=$2", warehouse, tenant)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatal("expected one isolated manifest", n, err)
	}
	write(map[string]string{"d": `{"ids":["v","y"]}`}, map[string]int64{"d": 3})
	recovered := publish()
	check(recovered)
	check(prior)
	if reconciled != 3 || deltas != 1 {
		t.Fatalf("recovery reconciled %d heads with %d total deltas", reconciled, deltas)
	}
	t.Log("RECOVERY_EXACT heads=3 prior=true")
	// Race a real replacement between native registration and the final
	// source fence. A reader must never see that intermediate generation.
	write(map[string]string{"d": `{"ids":["y","p"]}`}, map[string]int64{"d": 4})
	afterNative = func() {
		write(map[string]string{"d": `{"ids":["p","p","q"]}`}, map[string]int64{"d": 5})
	}
	if ok, err := counts.Step(ctx); !ok || !errors.Is(err, lakerecords.ErrConflict) || afterNative != nil {
		t.Fatalf("expected publication conflict after native writes, got %t %v", ok, err)
	}
	if _, err := a.CountSummaryProjection(ctx, tenant); err == nil {
		t.Fatal("unpublished counts escaped the checkpoint")
	}
	if _, err := a.CaptureMembershipProjectionCut(ctx, tenant, load); err == nil {
		t.Fatal("unpublished membership escaped the checkpoint")
	}
	check(recovered)
	// The rejected turn has a short queue backoff. Wait for eligibility
	// before making exactly one attempt at the newer source.
	time.Sleep(20 * time.Millisecond)
	pinned := publish()
	check(pinned)
	check(recovered)
	if deltas != 3 || reconciled != 3 {
		t.Fatalf("expected two more deltas without bootstrap, got %d deltas, %d reconciliations", deltas, reconciled)
	}
	t.Log("CONFLICT_EXACT intermediate_hidden=true pinned=true incremental_retry=true")
	// Keep all three physical reads active across retirement. Let a distinct
	// unpinned cut disappear, then bring back the same input after expiration.
	var latest generation
	var first map[int]pair
	duringRead = func() {
		tables := []string{pinned.counts.Published.ValuesTable, pinned.counts.Published.FieldsTable, pinned.members.Published.Table}
		retired := make([]int64, len(tables))
		change := func(i int, revision int64) {
			ids := make([]string, i)
			for j := range ids {
				ids[j] = fmt.Sprintf("rotation-%d", i)
			}
			record, _ := json.Marshal(map[string][]string{"ids": ids})
			write(map[string]string{"d": string(record)}, map[string]int64{"d": revision})
		}
		for i := 1; i <= 18; i++ {
			change(i, int64(5+i))
			if ok, e := counts.Step(ctx); !ok || e != nil {
				t.Fatal("retention turn", i, ok, e)
			}
			if i == 1 {
				first = readRanges()
				for k, name := range tables {
					head, e := load(ctx, name)
					if e != nil {
						t.Fatal(e)
					}
					retired[k] = head.SnapshotID
				}
			}
		}
		db, e := open(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer db.Close()
		for i, name := range tables {
			head, e := load(ctx, name)
			if e != nil {
				t.Fatal(e)
			}
			var n int
			if e = db.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_snapshots(?) WHERE snapshot_id=?`, head.MetadataLocation, retired[i]).Scan(&n); e != nil || n != 0 {
				t.Fatal("unpinned history survived", i, n, e)
			}
		}
		change(1, 24)
		latest = publish()
	}
	check(pinned)
	check(latest)
	// A returning value must get fresh versions at its original keys.
	// Unchanged partitions may still be shared by retained snapshots.
	var recreatedValues, recreatedMembers bool
	for id, before := range first {
		after := latest.ranges[id]
		recreated := func(a, b lakerecords.BulkRegistrationFile) bool {
			return a.Source != "" && a.Source == b.Source && a.VersionID != "" && b.VersionID != "" && a.VersionID != b.VersionID
		}
		recreatedValues = recreatedValues || recreated(before.Values, after.Values)
		recreatedMembers = recreatedMembers || recreated(before.Members, after.Members)
	}
	if !recreatedValues || !recreatedMembers {
		t.Fatal("expired keys did not return with new versions", recreatedValues, recreatedMembers)
	}
	t.Log("RANGE_RETENTION_EXACT expired_tables=3 pinned=true returned_input=true recreated_values=true recreated_members=true")

	// Interrupt a real three-table registration after its first commit.
	// The previous pinned result must survive both the split and rebuild.
	snapshots := func() [3]int64 {
		t.Helper()
		var ids [3]int64
		for i, name := range []string{latest.counts.Published.ValuesTable, latest.counts.Published.FieldsTable, latest.members.Published.Table} {
			h, e := load(ctx, name)
			if e != nil {
				t.Fatal(e)
			}
			ids[i] = h.SnapshotID
		}
		return ids
	}
	before := snapshots()
	write(map[string]string{"d": `{"ids":["restart","restart","other"]}`}, map[string]int64{"d": 25})
	interrupted, stop := context.WithCancel(ctx)
	defer stop()
	interrupted = lakerecords.WithFieldValuePhaseObserver(interrupted, func(e lakerecords.FieldValuePhaseEvent) {
		if e.Success && e.Phase == "count_ranges_values" {
			stop()
		}
	})
	if ok, e := counts.Step(interrupted); !ok || !errors.Is(e, context.Canceled) {
		t.Fatal("expected interrupted publication", ok, e)
	}
	split := snapshots()
	if before[0] == split[0] || before[1] != split[1] || before[2] != split[2] {
		t.Fatal("expected just the first native commit", before, split)
	}
	if _, e := a.CountSummaryProjection(ctx, tenant); e == nil {
		t.Fatal("partial counts visible")
	}
	if _, e := a.CaptureMembershipProjectionCut(ctx, tenant, load); e == nil {
		t.Fatal("partial membership visible")
	}
	check(latest)
	counts = newPublisher()
	time.Sleep(1100 * time.Millisecond) // interrupted turns retry after one second
	reconciledBefore := reconciled
	restarted := publish()
	if reconciled-reconciledBefore != 3 {
		t.Fatal("missing recovery of split heads")
	}
	check(restarted)
	check(latest)
	t.Log("SPLIT_RECOVERY_EXACT committed=1 hidden=true reconciled=3 pinned=true")
	t.Log("COUNT_PUBLISHER_EXACT initial=true replace=true delete=true insert=true stale_hidden=true prior=true fields=true skipped_generation=true")
}
