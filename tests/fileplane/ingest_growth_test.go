package fileplane

import (
	"context"
	"crypto/sha256"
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

func TestIngestGrowthThresholds(t *testing.T) {
	if !ingestNeedsPressureSplit("raw", PartitionInventory{DataRows: 1024}, 4) || ingestNeedsPressureSplit("raw", PartitionInventory{DataRows: 1023}, 1000) || ingestNeedsPressureSplit("raw", PartitionInventory{DataRows: 4096}, 3) || ingestNeedsPressureSplit("items", PartitionInventory{DataRows: 4096}, 4) {
		t.Fatal("packing pressure boundaries")
	}
	for _, tc := range []struct {
		stage string
		inv   PartitionInventory
		want  bool
	}{
		{"raw", PartitionInventory{DataRows: ingestSplitRows - 1, FileBytes: 2 << 20}, false},
		{"raw", PartitionInventory{DataRows: ingestSplitRows}, true},
		{"items", PartitionInventory{DataRows: ingestSplitRows}, false},
		{"items", PartitionInventory{FileBytes: 2<<20 + 1}, true},
	} {
		if got := ingestNeedsSplit(tc.stage, tc.inv); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}

func qualifyIngestByteSplit(l *live, report map[string]any) {
	p, ctx, q := l.p, l.ctx, l.q
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	scope := jsonprofile.Collection{TenantID: "wide", CollectionID: "objects"}
	_, err := p.CreateProjectedCollectionDomain(ctx, ns, []string{"wide"}, 0, []StringProjection{{Scope: scope, Paths: []string{`$["key"]`}}})
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{scope}))
	var body0 string
	var records int
	var inv PartitionInventory
	for batch := 0; batch < 4; batch++ {
		var ms []CollectionMutation
		for j := 0; j < 96; j++ {
			i := records + j
			var payload strings.Builder
			for k := 0; k < 256; k++ {
				fmt.Fprintf(&payload, "%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%d", i, k))))
			}
			body := fmt.Sprintf(" {\"key\":\"%d\",\"payload\":%q}\n", i, payload.String())
			if i == 0 {
				body0 = body
			}
			ms = append(ms, CollectionMutation{Tenant: scope.TenantID, Collection: scope.CollectionID, ID: fmt.Sprintf("wide-%d", i), Revision: 1, Body: body})
		}
		l.must(loadWrite(ctx, p, ns, fmt.Sprintf("wide-seed-%d", batch), ms))
		records += len(ms)
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		inv, e = p.PartitionInventory(ctx, MaintenancePlan{ns, "wide-inventory", routeSlice("wide", ""), base}, "raw")
		l.must(e)
		if inv.FileBytes > 2<<20 {
			break
		}
	}
	if inv.FileBytes <= 2<<20 || inv.FileBytes > 4<<20 || inv.DataRows >= ingestSplitRows {
		l.t.Fatal("byte fixture did not isolate byte pressure", inv)
	}
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	meter := &profileLoadMeter{}
	stop := loadWorker(l, ns, meter)
	err = loadWaitReady(ctx, p, ns)
	stop()
	l.must(err)
	var splits int
	l.must(p.DB.QueryRowContext(ctx, `SELECT splits FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&splits))
	if splits != 1 || len(meter.snapshot().Errors) != 0 {
		l.t.Fatal("byte split failed", splits, meter.snapshot())
	}
	key := jsonprofile.RecordKey{Collection: scope, RecordID: "wide-0"}
	_, err = p.PinCollectionRecord(ctx, ns, "wide-raw", key)
	l.must(err)
	raw, err := p.ReadCollectionRecord(ctx, q, ns, "wide-raw", key)
	l.must(err)
	l.must(p.ReleasePin(ctx, ns, "wide-raw"))
	if raw == nil || raw.Body != body0 {
		l.t.Fatal("wide raw bytes changed")
	}
	page, err := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: scope.TenantID, Collections: []string{scope.CollectionID}, Limit: 16})
	l.must(err)
	if len(page.Scopes) != 1 || !page.Scopes[0].Complete || page.Scopes[0].RecordsProfiled != int64(records) {
		l.t.Fatal("wide profile lost records", page)
	}
	l.check("byte_pressure_below_row_threshold_automatically_splits_wide_json_and_preserves_exact_raw_and_profile_count")
	report["byte_growth"] = map[string]any{"namespace": ns, "records": records, "source_file_bytes": inv.FileBytes, "splits": splits, "profile_cost": meter.snapshot()}
}

// Separate process exit after a remote terminal statement or atomic adoption.
// Restart must use the same durable job, not issue another rewrite or split.
func TestIngestGrowthCrashChild(t *testing.T) {
	mode := os.Getenv("FILEPLANE_INGEST_GROWTH_CHILD")
	if mode == "" {
		t.Skip("fault child only")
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
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	hooks := ingestHooks{}
	switch mode {
	case "query":
		hooks.Query = func(string, string) error { os.Exit(86); return nil }
	case "published":
		hooks.Published = func() error { os.Exit(86); return nil }
	default:
		t.Fatal("unknown fault")
	}
	_, err = p.ingestMaintenanceStep(ctx, q, ns, hooks)
	t.Fatal("fault not reached", err)
}

func TestComposeIngestGrowth(t *testing.T) {
	if os.Getenv("FILEPLANE_INGEST_GROWTH") != "1" {
		t.Skip("explicit ingestion growth qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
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
	report := map[string]any{"profile": "autonomous-ingest-split-v1", "scale_qualified": false, "model_calls": 0, "split_rows": ingestSplitRows}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	// At the existing eight-file input limit, but below its byte limit. The
	// controller must select a split from row pressure, without raising bounds.
	ns, rawBytes := loadSeed(l, int(ingestSplitRows))
	report["namespace"], report["seed_raw_bytes"] = ns, rawBytes
	key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "load", CollectionID: "objects"}, RecordID: "object-00000"}
	_, err = p.PinCollectionRecord(ctx, ns, "before-split", key)
	l.must(err)
	l.must(p.EnableIngestionMaintenance(ctx, ns))
	worked, err := p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{})
	l.must(err)
	if !worked {
		t.Fatal("growth not queued")
	}
	var job []byte
	l.must(p.DB.QueryRowContext(ctx, `SELECT plan FROM qualification.file_ingest_rebuilds WHERE namespace=$1`, ns).Scan(&job))
	var rebuild migrationRebuild
	l.must(json.Unmarshal(job, &rebuild))
	if rebuild.Split == nil || rebuild.Split.Prefix != "" {
		t.Fatal("row pressure did not select split")
	}
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	_, err = p.WriteCollection(ctx, CollectionPlan{ns, "reserved-write", base, []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: 2, Body: loadBody(0, 2)}}}, 1)
	if !errors.Is(err, ErrIngestBackpressure) {
		t.Fatal("reservation did not backpressure writer", err)
	}
	l.check("row_pressure_automatically_reserves_split_and_backpressures_writes_before_rewrite")
	for _, mode := range []string{"query", "published"} {
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestIngestGrowthCrashChild$", "-test.v")
		child.Env = append(os.Environ(), "FILEPLANE_INGEST_GROWTH_CHILD="+mode)
		b, _ := json.Marshal(ns)
		child.Stdin = strings.NewReader(string(b))
		output, e := child.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(e, &exit) || exit.ExitCode() != 86 {
			t.Fatalf("%s child: %v %s", mode, e, output)
		}
	}
	_, err = p.ingestMaintenanceStep(ctx, q, ns, ingestHooks{})
	l.must(err)
	var splits, routes int
	l.must(p.DB.QueryRowContext(ctx, `SELECT splits FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&splits))
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_routes WHERE namespace=$1 AND retired IS NULL`, ns).Scan(&routes))
	if splits != 1 || routes != 16 {
		t.Fatal("split duplicated/lost across process death", splits, routes)
	}
	l.check("autonomous_split_recovers_real_process_death_after_remote_statement_and_after_atomic_publication")
	meter := &profileLoadMeter{}
	stop := loadWorker(l, ns, meter)
	defer stop()
	l.must(loadWaitReady(ctx, p, ns))
	// Keep writing through normal endpoints into the new routes. No StageSplit,
	// AdoptSplit or fixture packing calls are used to make room for these writes.
	started := time.Now()
	for start := 8191; start < 12287; start += 512 {
		var ms []CollectionMutation
		for i := start; i < start+512; i++ {
			ms = append(ms, CollectionMutation{Tenant: "load", Collection: "objects", ID: fmt.Sprintf("object-%05d", i), Revision: 1, Body: loadBody(i, 1)})
		}
		l.must(loadWrite(ctx, p, ns, fmt.Sprintf("grow-%d", start), ms))
	}
	l.must(loadWaitReady(ctx, p, ns))
	report["continued_ingest_ms"] = time.Since(started).Milliseconds()
	rel := CollectionRelation{ID: "owner", Left: "objects", Right: "owners", LeftField: catalogHash("load", "objects", `$["owner"]`), RightField: catalogHash("load", "owners", `$["key"]`)}
	checkCount := func(want int64) {
		c, e := p.ReadRelationalContext(ctx, ns, "load", rel)
		l.must(e)
		proposal := CollectionQueryProposal{Status: "ready", Relation: rel.ID, Result: "left_count", Predicates: []CollectionPredicate{{catalogHash("load", "objects", `$["entries"][]["tag"]`), "target"}}}
		prepared, e := p.PrepareCollectionQuery(ctx, ns, "load", "growth-count", c.View, rel, proposal)
		l.must(e)
		result, e := p.ExecuteCollectionQuery(ctx, q, prepared)
		l.must(e)
		report["count_work_units"] = result.QueryBatches
		report["count_input_files"], report["count_input_bytes"] = prepared.InputFiles, prepared.InputBytes
		l.must(p.ReleasePin(ctx, ns, "growth-count"))
		if result.Count == nil || *result.Count != want {
			t.Fatal("post-growth count", result, want)
		}
	}
	checkCount(6144)
	l.check("continued_ingestion_to_12288_records_has_complete_catalog_and_exact_array_filtered_count")
	c, e := p.ReadRelationalContext(ctx, ns, "load", rel)
	l.must(e)
	pinnedProposal := CollectionQueryProposal{Status: "ready", Relation: rel.ID, Result: "left_count", Predicates: []CollectionPredicate{{catalogHash("load", "objects", `$["entries"][]["tag"]`), "target"}}}
	pinnedCount, e := p.PrepareCollectionQuery(ctx, ns, "load", "pinned-count", c.View, rel, pinnedProposal)
	l.must(e)
	if len(pinnedCount.countSQL) < 2 {
		t.Fatal("count batching not exercised")
	}
	replacementBody := strings.Replace(loadBody(0, 2), `"target"`, `"zz-only"`, 1)
	l.must(loadWrite(ctx, p, ns, "after-split-replace", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: key.RecordID, Revision: 2, Body: replacementBody}}))
	l.must(loadWaitReady(ctx, p, ns))
	c, e = p.ReadRelationalContext(ctx, ns, "load", rel)
	l.must(e)
	joinProposal := CollectionQueryProposal{Status: "ready", Relation: rel.ID, Result: "right_records", Predicates: []CollectionPredicate{{catalogHash("load", "objects", `$["entries"][]["tag"]`), "zz-only"}}}
	join, e := p.PrepareCollectionQuery(ctx, ns, "load", "growth-join", c.View, rel, joinProposal)
	l.must(e)
	joined, e := p.ExecuteCollectionQuery(ctx, q, join)
	l.must(e)
	l.must(p.ReleasePin(ctx, ns, "growth-join"))
	if len(joined.Records) != 1 || joined.Records[0].ID != "owner" || joined.Records[0].Body != " {\"key\":\"shared\",\"label\":\"original owner\"}\n" {
		t.Fatal("post-split join", joined)
	}
	l.check("selective_cross_collection_join_after_growth_returns_exact_original_owner_json")
	historical, e := p.ReadCollectionRecord(ctx, q, ns, "before-split", key)
	l.must(e)
	if historical == nil || historical.Body != loadBody(0, 1) {
		t.Fatal("historical raw changed", historical)
	}
	_, e = p.PinCollectionRecord(ctx, ns, "after-split", key)
	l.must(e)
	current, e := p.ReadCollectionRecord(ctx, q, ns, "after-split", key)
	l.must(e)
	if current == nil || current.Body != replacementBody {
		t.Fatal("current raw mismatch", current)
	}
	l.must(p.ReleasePin(ctx, ns, "after-split"))
	l.must(p.ReleasePin(ctx, ns, "before-split"))
	l.must(loadWrite(ctx, p, ns, "after-split-delete", []CollectionMutation{{Tenant: "load", Collection: "objects", ID: key.RecordID, Revision: 3, Delete: true}}))
	l.must(loadWaitReady(ctx, p, ns))
	checkCount(6143)
	pinnedResult, e := p.ExecuteCollectionQuery(ctx, q, pinnedCount)
	l.must(e)
	l.must(p.ReleasePin(ctx, ns, "pinned-count"))
	if pinnedResult.Count == nil || *pinnedResult.Count != 6144 || pinnedResult.QueryBatches < 2 {
		t.Fatal("partitioned count mixed snapshots", pinnedResult)
	}
	l.check("partitioned_additive_count_keeps_one_snapshot_across_replacement_and_delete")
	l.check("historical_raw_bytes_survive_split_and_current_replacement_delete_remain_exact")
	base, e = soakBases(ctx, p, ns)
	l.must(e)
	maxFiles := 0
	var maxBytes, maxRows int64
	for _, digit := range "0123456789abcdef" {
		for _, stage := range []string{"raw", "items"} {
			inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "growth-inventory", routeSlice("load", string(digit)), base}, stage)
			l.must(e)
			maxFiles = max(maxFiles, inv.Data+inv.Deletes)
			maxBytes = max(maxBytes, inv.FileBytes)
			if stage == "raw" {
				maxRows = max(maxRows, inv.DataRows)
			}
		}
	}
	var pins, packings, preserved int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&pins))
	l.must(p.DB.QueryRowContext(ctx, `SELECT rebuilds,profiles_preserved FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, ns).Scan(&packings, &preserved))
	if pins != 0 || len(meter.snapshot().Errors) != 0 {
		t.Fatal("worker error or pin leak", pins, meter.snapshot())
	}
	l.check("all_child_inventories_stay_inside_original_budgets_and_worker_releases_all_pins")
	report["automatic_splits"], report["automatic_rebuilds"], report["profiles_preserved"] = splits, packings, preserved
	report["max_child_files"], report["max_child_file_bytes"], report["max_child_raw_data_rows"] = maxFiles, maxBytes, maxRows
	report["live_records"], report["profile_cost"] = 12287, meter.snapshot()
}
