package fileplane

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

func TestComposeCollectionProfiles(t *testing.T) {
	if os.Getenv("FILEPLANE_PROFILE") != "1" {
		t.Skip("explicit bounded collection-profile qualification")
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
	report := map[string]any{"profile": "bounded-collection-profiling", "scale_qualified": false, "generic_collection_api": false, "collection_identity_in_writer": false, "persistent_profile_jobs": false, "model_calls": 0}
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
	write := func(op string, mutations []Mutation) {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		plan := Plan{ns, op, base, mutations}
		for _, stage := range []string{"raw", "items"} {
			prepared, e := p.Prepare(ctx, plan, stage, 1)
			l.must(e)
			l.commitAndClose(prepared)
		}
		l.must(p.Publish(ctx, plan, 1))
		_, e = p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
		applyState(state, plan)
	}
	target := routeHash("id-0")[:1]
	var mutations []Mutation
	var ids []string
	for i := 0; i < 256; i++ {
		id := fmt.Sprintf("id-%d", i)
		legacy := ""
		if routeHash(id)[:1] == target {
			ids = append(ids, id)
			if len(ids) == 1 {
				legacy = `,"retired_field":true`
			}
		}
		body := fmt.Sprintf(`{"external_id":%q,"nested":{"enabled":true,"date":"2026-09-19","uuid":"12345678-1234-1234-1234-123456789abc"},"software":[{"name":"one","version":"1"},{"name":"two","version":null}],"exact":9007199254740993%s}`, id, legacy)
		mutations = append(mutations, Mutation{"a", id, 1, body, false})
	}
	if len(ids) < 3 {
		t.Fatal("fixture lacks target records")
	}
	mutations = append(mutations, Mutation{"b", ids[0], 1, `{"wrong_tenant_only":"never-profile"}`, false})
	write("seed", mutations)
	old, err := p.PinRoutedCurrent(ctx, ns, "profile-old")
	l.must(err)
	// This fixture namespace's tenant-a scope is one explicitly bound collection.
	// It does NOT pretend the old file writer already stores collection identity.
	scope := jsonprofile.Collection{TenantID: "a", CollectionID: "generic-fixture"}
	type scanEvidence struct {
		Files, Deletes, MetadataOpens       int
		SelectedBytes, ProcessedBytes, Rows int64
	}
	profile := func(pin RoutedPublication) (jsonprofile.Summary, scanEvidence) {
		slice := routeSlice("a", target)
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "profile-inventory", slice, map[string]string{"raw": pin.RawLocation, "items": pin.ItemsLocation}}, "raw")
		l.must(e)
		// Fixed row/response admission for this bridge; larger slices require a
		// streaming reader, not silently accepting LIMIT as complete coverage.
		result, e := q.Query(ctx, fmt.Sprintf("SELECT body FROM lake.%s.raw FOR VERSION AS OF %d WHERE tenant='a' AND slice=%s LIMIT 1025", ns, pin.RawSnapshot, sqlString(slice)))
		l.must(e)
		if len(result.Rows) > 1024 {
			t.Fatal("profile bridge row budget")
		}
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: slice, Snapshot: fmt.Sprintf("%s@%d", ns, pin.RawSnapshot)}, jsonprofile.DefaultLimits())
		l.must(e)
		bytes := 0
		for _, row := range result.Rows {
			if len(row) != 1 {
				t.Fatal("profile row shape")
			}
			var body string
			l.must(json.Unmarshal(row[0], &body))
			bytes += len(body)
			if bytes > 4<<20 {
				t.Fatal("profile bridge raw bytes budget")
			}
			l.must(prof.Observe([]byte(body)))
		}
		return prof.Summary(), scanEvidence{inv.Data, inv.Deletes, inv.Opens, inv.FileBytes, result.Stats.ProcessedBytes, int64(len(result.Rows))}
	}
	find := func(s jsonprofile.Summary, path string) *jsonprofile.Field {
		for _, f := range s.Fields {
			if f.Path == path {
				return &f
			}
		}
		return nil
	}
	before, beforeScan := profile(old)
	report["before_scan"] = beforeScan
	if !before.Complete || before.RecordsProfiled != int64(len(ids)) || find(before, `$["wrong_tenant_only"]`) != nil || find(before, `$["retired_field"]`) == nil {
		t.Fatal("source scope/profile coverage")
	}
	versions := find(before, `$["software"][]["version"]`)
	if versions == nil || versions.Documents != int64(len(ids)) || versions.Occurrences != int64(2*len(ids)) || versions.Types["null"] != int64(len(ids)) {
		t.Fatal("array profile semantics")
	}
	l.check("pinned_raw_slice_infers_generic_paths_formats_types_and_array_ancestry")
	write("replace-delete", []Mutation{{"a", ids[0], 2, `{"external_id":17,"new_field":"2026-09-19T00:00:00Z"}`, false}, {"a", ids[1], 2, "", true}})
	current, err := p.PinRoutedCurrent(ctx, ns, "profile-new")
	l.must(err)
	after, afterScan := profile(current)
	report["after_scan"] = afterScan
	if !after.Complete || after.RecordsProfiled != int64(len(ids)-1) || find(after, `$["retired_field"]`) != nil || find(after, `$["new_field"]`) == nil || after.Source.Snapshot == before.Source.Snapshot {
		t.Fatal("rebuild retained obsolete schema evidence")
	}
	idField := find(after, `$["external_id"]`)
	if idField == nil || idField.DistinctEstimate != float64(len(ids)-1) || idField.Types["number"] != 1 || idField.Types["string"] != int64(len(ids)-2) {
		t.Fatal("rebuild distinct/type evidence", idField)
	}
	again, _ := profile(old)
	if mustJSON(again) != mustJSON(before) {
		t.Fatal("old profile changed")
	}
	l.must(soakFinalOracle(ctx, p, q, ns, state))
	l.must(p.ReleasePin(ctx, ns, "profile-old"))
	l.must(p.ReleasePin(ctx, ns, "profile-new"))
	l.check("replacement_delete_rebuild_removes_obsolete_evidence_and_old_snapshot_stays_exact")
	// Component growth test: these generated rows stream through the profiler,
	// not through S3/Trino. Keep that separate from the real slice test above.
	var growth []map[string]any
	var fixed jsonprofile.StateSize
	for _, count := range []int{1000, 10000, 100000, 1000000} {
		limits := jsonprofile.DefaultLimits()
		limits.Records = int64(count)
		prof, e := jsonprofile.New(jsonprofile.Source{Collection: scope, Slice: "generated", Snapshot: fmt.Sprint(count)}, limits)
		l.must(e)
		var start, end runtime.MemStats
		runtime.ReadMemStats(&start)
		at := time.Now()
		for i := 0; i < count; i++ {
			if i%10000 == 0 {
				l.must(ctx.Err())
			}
			l.must(prof.Observe([]byte(fmt.Sprintf(`{"id":"value-%d","enabled":true,"array":[{"code":"code-%d"}]}`, i, i))))
		}
		runtime.ReadMemStats(&end)
		summary := prof.Summary()
		size := prof.StateSize()
		estimated := find(summary, `$["id"]`).DistinctEstimate
		if !summary.Complete || summary.RecordsProfiled != int64(count) || math.Abs(estimated-float64(count))/float64(count) > 0.35 {
			t.Fatal("growth profile coverage/estimate", count, estimated)
		}
		if count == 1000 {
			fixed = size
		} else if size != fixed {
			t.Fatal("retained profile state grew with distinct values", fixed, size)
		}
		encoded, e := json.Marshal(summary)
		l.must(e)
		if len(encoded) > limits.MetadataBytes+16384 {
			t.Fatal("profile output bytes")
		}
		memory, e := selfMemory()
		l.must(e)
		if memory["peak"]*100 > memory["max"]*95 || memory["event_oom"] != 0 || memory["event_oom_kill"] != 0 {
			t.Fatal("profiler process memory gate", memory)
		}
		growth = append(growth, map[string]any{"records": count, "elapsed_ms": time.Since(at).Milliseconds(), "distinct_estimate": estimated, "state": size, "summary_bytes": len(encoded), "allocated_bytes": end.TotalAlloc - start.TotalAlloc, "writer_memory": memory})
		t.Logf("PROFILE_GROWTH records=%d retained_hashes=%d elapsed_ms=%d", count, size.RetainedHashes, time.Since(at).Milliseconds())
	}
	report["component_growth_not_storage_load"] = growth
	l.check("one_million_distinct_value_stream_retains_constant_field_sketch_and_metadata_state")
}
