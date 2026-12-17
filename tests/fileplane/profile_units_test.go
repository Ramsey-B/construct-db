package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/apache/iceberg-go"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestProfileDeleteBounds(t *testing.T) {
	file := func(kind iceberg.ManifestEntryContent, lo, hi string) iceberg.DataFile {
		b, e := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), kind, "s3://test/file", iceberg.ParquetFile, nil, nil, nil, 1, 100)
		if e != nil {
			t.Fatal(e)
		}
		return b.EqualityFieldIDs([]int{1, 2, 5, 7}).LowerBoundValues(map[int][]byte{2: []byte(lo)}).UpperBoundValues(map[int][]byte{2: []byte(hi)}).Build()
	}
	data := file(iceberg.EntryContentData, "b", "d")
	for _, tc := range []struct {
		lo, hi string
		match  bool
	}{{"a", "a", false}, {"d", "z", true}, {"c", "c", true}, {"e", "z", false}, {"z", "a", true}, {"\xff", "z", true}} {
		if got := profileDeleteMayMatch(data, file(iceberg.EntryContentEqDeletes, tc.lo, tc.hi)); got != tc.match {
			t.Fatal(tc, got)
		}
	}
	if _, err := profileParquetBudget([]byte("invalid"), 1); err == nil {
		t.Fatal("bad parquet")
	}
}

func TestProjectionContractFields(t *testing.T) {
	d := StringProjection{jsonprofile.Collection{TenantID: "tenant", CollectionID: "objects"}, []string{`$["owner"]`, `$["entries"][]["tag"]`}, `$["entries"]`}
	c := RelationalContext{Evidence: projectionContextEvidence, Fields: map[string][]jsonprofile.Field{"objects": projectionContractFields(d)}}
	f, err := relationField(c, "objects", catalogHash("tenant", "objects", `$["entries"][]["tag"]`))
	if err != nil || len(f.ArrayAncestors) != 1 || f.Documents != 0 || f.DistinctEstimate != 0 {
		t.Fatal(f, err)
	}
	c.Evidence = ""
	if _, err = relationField(c, "objects", f.ID); err == nil {
		t.Fatal("zero observed count treated as inferred evidence")
	}
}

func TestComposeProfileUnits(t *testing.T) {
	if os.Getenv("FILEPLANE_PROFILE_UNITS") != "1" {
		t.Skip("explicit native profile qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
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
	l.must(p.Bootstrap(ctx))
	report := map[string]any{"profile": "native-unit-recovery-v1", "scale_qualified": false, "model_calls": 0}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	qualifyIngestAdmissionRace(l)
	qualifyNativeTerminalTurn(l)
	qualifyProfilePlanReuse(l)
	qualifyMaintenanceContinuation(l)
	qualifyOptimisticIngest(l)
	qualifyIdleQueueProbes(l)
	ns, _ := loadSeed(l, 4096)
	report["namespace"] = ns
	// Actual process death after the first native evidence commit.
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProfileCrashChild$", "-test.v")
	child.Env = append(os.Environ(), "FILEPLANE_PROFILE_CRASH=unit")
	b, _ := json.Marshal(ns)
	child.Stdin = strings.NewReader(string(b))
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		t.Fatalf("unit crash: %v %s", err, out)
	}
	var cached int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_units WHERE namespace=$1`, ns).Scan(&cached))
	if cached != 1 {
		t.Fatal("no durable unit", cached)
	}
	meter := &profileLoadMeter{}
	stop := loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	if cost := meter.snapshot(); cost.NativeDataRows <= 0 || cost.NativeDataRows >= 4096 || cost.EOFPasses != 1 || len(cost.Errors) != 0 {
		t.Fatal("native restart rescanned completed source", cost)
	}
	l.check("process_death_after_unit_commit_resumes_without_rescanning_completed_file")
	// Keep the second source file unchanged while replacing a key in the first.
	l.must(loadWrite(ctx, p, ns, "unit-replace", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: strings.TrimSpace(loadBody(0, 2))[:len(strings.TrimSpace(loadBody(0, 2)))-1] + `,"late_only":"present"}`}}))
	// No profiler has caught up: the execution contract must admit exact queries.
	rel := CollectionRelation{ID: "owner", Left: "objects", Right: "owners", LeftField: catalogHash("load", "objects", `$["owner"]`), RightField: catalogHash("load", "owners", `$["key"]`)}
	c, err := p.ReadRelationalContext(ctx, ns, "load", rel)
	l.must(err)
	if c.Evidence != projectionContextEvidence {
		t.Fatal("pending catalog not separated", c)
	}
	proposal := CollectionQueryProposal{Status: "ready", Relation: rel.ID, Result: "left_count", Predicates: []CollectionPredicate{{catalogHash("load", "objects", `$["entries"][]["tag"]`), "target"}}}
	prepared, err := p.PrepareCollectionQuery(ctx, ns, "load", "contract", c.View, rel, proposal)
	l.must(err)
	result, err := p.ExecuteCollectionQuery(ctx, q, prepared)
	l.must(err)
	l.must(p.ReleasePin(ctx, ns, "contract"))
	if result.Count == nil || *result.Count != 2048 {
		t.Fatal("contract exact count", result)
	}
	l.check("fresh_exact_projected_count_admitted_while_catalog_pending_without_stale_range_pruning")
	meter = &profileLoadMeter{}
	stop = loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	cost := meter.snapshot()
	report["replacement_cost"] = cost
	if cost.NativeDataRows >= 4096 || cost.NativeDataRows <= 0 || cost.NativeDeleteRows < 1 {
		t.Fatal("unchanged file not reused or deletes not read", cost)
	}
	_, summary, _, err := p.ReadSliceProfile(ctx, ns, routeSlice("load", ""))
	l.must(err)
	found := false
	for _, col := range summary.Collections {
		for _, f := range col.Fields {
			found = found || f.Path == `$["late_only"]`
		}
	}
	if !found {
		t.Fatal("late field missing")
	}
	l.check("replacement_reuses_disjoint_file_evidence_and_discovers_late_field")
	// Deletion drops both the record and its unique field rather than subtracting
	// from sketches/extrema or preserving the former whole-slice summary.
	l.must(loadWrite(ctx, p, ns, "unit-delete", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 3, Delete: true}}))
	meter = &profileLoadMeter{}
	stop = loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	_, summary, _, err = p.ReadSliceProfile(ctx, ns, routeSlice("load", ""))
	l.must(err)
	var count int64
	for _, col := range summary.Collections {
		count += col.RecordsSeen
		for _, f := range col.Fields {
			if f.Path == `$["late_only"]` {
				t.Fatal("deleted unique field retained")
			}
		}
	}
	if count != 4095 {
		t.Fatal(count)
	}
	l.check("delete_replaces_affected_evidence_and_removes_unique_field_with_exact_live_count")
	// Restore valid input, enable autonomous packing, and fault after a terminal
	// native rewrite statement. Restart must reconcile, not submit it twice.
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	for i := 0; i < 3; i++ {
		worked, e := p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{})
		l.must(e)
		if !worked {
			break
		}
		var jobs int
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_ingest_rebuilds WHERE namespace=$1`, ns).Scan(&jobs))
		if jobs > 0 {
			break
		}
	}
	crash := errors.New("simulated worker loss after terminal statement")
	_, err = p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{Query: func(string, string) error { return crash }})
	if !errors.Is(err, crash) {
		t.Fatal("maintenance fault not reached", err)
	}
	_, err = p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{Published: func() error { return crash }})
	if !errors.Is(err, crash) {
		t.Fatal("adoption fault not reached", err)
	}
	_, err = p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{})
	l.must(err)
	var rebuilds int
	l.must(p.DB.QueryRowContext(ctx, `SELECT rebuilds FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&rebuilds))
	if rebuilds != 1 {
		t.Fatal("rebuild replay", rebuilds)
	}
	l.check("autonomous_ingest_rebuild_recovers_terminal_statement_and_adoption_without_duplicate_publication")
	var preserved, units int
	l.must(p.DB.QueryRowContext(ctx, `SELECT profiles_preserved,units_preserved FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&preserved, &units))
	if preserved != 1 || units != 1 {
		t.Fatal("compaction did not preserve complete source evidence", preserved, units)
	}
	status, carried, _, e := p.ReadSliceProfile(ctx, ns, routeSlice("load", ""))
	l.must(e)
	if status != "ready" || carried == nil || !carried.Complete || carried.RawSnapshot == summary.RawSnapshot {
		t.Fatal("profile was invalidated or not rebound at adoption", status, carried)
	}
	// Force an otherwise unnecessary profile attempt to verify that the output
	// file cache was rekeyed, not merely that a ready-status flag survived.
	tx, e := p.DB.BeginTx(ctx, nil)
	l.must(e)
	l.must(enqueueProfileSlices(ctx, tx, ns, []string{"load"}, []string{routeSlice("load", "")}))
	l.must(tx.Commit())
	meter = &profileLoadMeter{}
	stop = loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	if cost := meter.snapshot(); cost.NativeDataRows != 0 || cost.NativeObjectBytes != 0 || cost.EOFPasses != 1 || len(cost.Errors) != 0 {
		t.Fatal("compaction reprofiled unchanged content", cost)
	}
	l.check("compaction_atomically_preserves_complete_profile_and_output_unit_reuses_evidence_without_raw_reads")
	report["compaction_profiles_preserved"], report["compaction_units_preserved"] = preserved, units
	// A type change in a required projected field must not get this fallback.
	l.must(loadWrite(ctx, p, ns, "unit-type-drift", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00001", Revision: 2, Body: `{"owner":7,"entries":[]}`}}))
	if _, err = p.ReadRelationalContext(ctx, ns, "load", rel); !errors.Is(err, ErrRelational) {
		t.Fatal("incomplete projection admitted", err)
	}
	l.check("required_projection_type_drift_refuses_instead_of_answering_from_old_catalog")
	l.must(loadWrite(ctx, p, ns, "unit-restore", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00001", Revision: 3, Body: loadBody(1, 3)}}))
	meter = &profileLoadMeter{}
	stop = loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	var pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&pins))
	if pins != 0 {
		t.Fatal("native pin leak", pins)
	}
	l.check("post_compaction_profile_completes_and_releases_attempt_and_maintenance_pins")
	report["automatic_rebuilds"] = rebuilds
	report["final_live_records"] = 4095
	qualifyIngestByteSplit(l, report)
}
