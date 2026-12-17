package fileplane

import (
	"context"
	"crypto/sha256"
	"database/sql"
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

func TestProfileResultBounds(t *testing.T) {
	a := &profileAttempt{Namespace: "fp_1", Tenant: "a", Slice: "slice", Generation: 1, Source: RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1}, RouteVersion: 1}}
	row := func(c, b string) []json.RawMessage {
		x, _ := json.Marshal(c)
		y, _ := json.Marshal(b)
		return []json.RawMessage{x, y}
	}
	result := trino.Result{Rows: [][]json.RawMessage{row("c", `{"a":[{"n":1},{"n":null}]}`), row("bad", `{"a":1,"a":2}`)}}
	out, err := profileResult(a, result)
	if err != nil || out.Complete || len(out.Collections) != 2 {
		t.Fatal(out, err)
	}
	for _, s := range out.Collections {
		if s.Source.TenantID != "a" || s.Source.Snapshot != "fp_1@1" {
			t.Fatal("unbound source")
		}
	}
	private, err := decodeSliceEvidence(out, out.mergeState)
	if err != nil || len(private) != 2 {
		t.Fatal("private merge state", err)
	}
	public, _ := json.Marshal(out)
	if strings.Contains(string(public), "hashes") || strings.Contains(string(public), "mergeState") {
		t.Fatal("private state in public summary")
	}
	corrupt := append([]byte(nil), out.mergeState...)
	corrupt[len(corrupt)-1] = '!'
	if _, err := decodeSliceEvidence(out, corrupt); err == nil {
		t.Fatal("corrupt state accepted")
	}
	out.Generation++
	if _, err := decodeSliceEvidence(out, out.mergeState); err == nil {
		t.Fatal("generation mismatch accepted")
	}
	out.Generation--
	if _, err := decodeSliceEvidence(out, nil); err == nil {
		t.Fatal("legacy summary treated as mergeable")
	}
	if _, err := profileResult(a, trino.Result{Rows: make([][]json.RawMessage, 1025)}); err == nil {
		t.Fatal("row budget")
	}
	var rows [][]json.RawMessage
	for i := 0; i < 33; i++ {
		rows = append(rows, row(fmt.Sprint(i), "null"))
	}
	if _, err := profileResult(a, trino.Result{Rows: rows}); err == nil {
		t.Fatal("collection fanout budget")
	}
	if _, err := profileResult(a, trino.Result{Rows: [][]json.RawMessage{row("c", `"`+strings.Repeat("x", 4<<20)+`"`)}}); err == nil {
		t.Fatal("byte budget")
	}
}

func TestProfileCrashChild(t *testing.T) {
	phase := os.Getenv("FILEPLANE_PROFILE_CRASH")
	if phase == "" {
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
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	exit := func(*profileAttempt) { os.Exit(86) }
	hooks := profileHooks{}
	switch phase {
	case "claimed":
		hooks.Claimed = exit
	case "result":
		hooks.Result = exit
	case "submitted":
		hooks.Submitted = exit
	case "checkpoint":
		hooks.Checkpointed = exit
	case "unit":
		hooks.UnitCommitted = exit
	case "collection":
		hooks.CollectionPageCommitted = exit
	case "unitpage":
		hooks.UnitPageStaged = exit
	default:
		t.Fatal("unknown crash phase")
	}
	if phase == "collection" || phase == "unitpage" {
		for i := 0; i < 20; i++ {
			if _, e := p.profileStepMode(ctx, q, ns, hooks, true); e != nil {
				t.Fatal(e)
			}
		}
		t.Fatal("paged crash hook not reached")
	}
	_, err = p.profileStepMode(ctx, q, ns, hooks, phase == "unit")
	t.Fatal("crash hook not reached", err)
}

func TestComposeProfileJobs(t *testing.T) {
	if os.Getenv("FILEPLANE_PROFILE_JOBS") != "1" {
		t.Skip("explicit profile queue qualification")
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
	report := map[string]any{"profile": "automatic-durable-stream-profiles-v2", "scale_qualified": false, "persistent_profile_jobs": true, "worker_concurrency_per_domain": 1, "collections_per_job_limit": 32, "raw_rows_per_page_limit": profilePageRows, "raw_bytes_per_page_limit": profilePageBytes, "model_calls": 0}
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
	newDomain := func() string {
		ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
		_, e := p.CreateCollectionDomain(ctx, ns, []string{"a"}, 0)
		l.must(e)
		l.must(p.EnableLifecycle(ctx, ns))
		l.must(p.RegisterCollections(ctx, ns, []jsonprofile.Collection{{TenantID: "a", CollectionID: "c"}, {TenantID: "a", CollectionID: "d"}}))
		return ns
	}
	ns := newDomain()
	report["namespace"] = ns
	slice := routeSlice("a", "")
	prepare := func(ns, op string, ms []CollectionMutation) CollectionPlan {
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		plan := CollectionPlan{Namespace: ns, Operation: op, Base: base, Mutations: ms}
		for _, stage := range []string{"raw", "items"} {
			prep, e := p.PrepareCollection(ctx, plan, stage, 1)
			l.must(e)
			l.commitAndClose(prep)
		}
		return plan
	}
	write := func(ns, op string, ms []CollectionMutation) {
		plan := prepare(ns, op, ms)
		l.must(p.PublishCollection(ctx, plan, 1))
		_, e := p.CloseLifecycleOperation(ctx, ns, op, 1)
		l.must(e)
	}
	mutation := func(collection, id string, rev int64, body string) CollectionMutation {
		return CollectionMutation{Tenant: "a", Collection: collection, ID: id, Revision: rev, Body: body, Delete: body == ""}
	}
	plan := prepare(ns, "seed", []CollectionMutation{mutation("c", "id", 1, `{"old":1,"software":[{"name":"one","version":1},{"name":"two","version":null}]}`), mutation("d", "id", 1, `{"unrelated":true}`)})
	digest, err := plan.digest()
	l.must(err)
	injected := errors.New("publication failure after queue invalidation")
	err = p.publishDigestExtra(ctx, plan.binding(), 1, digest, func(tx *sql.Tx) error {
		if e := enqueueCollectionProfiles(ctx, tx, plan); e != nil {
			return e
		}
		return injected
	})
	if !errors.Is(err, injected) {
		t.Fatal(err)
	}
	var count int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1`, ns).Scan(&count))
	if count != 0 {
		t.Fatal("uncommitted publication queued work")
	}
	l.must(p.PublishCollection(ctx, plan, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, "seed", 1)
	l.must(err)
	write(ns, "coalesce", []CollectionMutation{mutation("c", "id", 2, `{"current":true}`)})
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND generation=2 AND status='pending'`, ns).Scan(&count))
	if count != 1 {
		t.Fatal("writes did not coalesce")
	}
	l.check("atomic_publication_enqueue_rollback_and_repeated_write_coalescing")
	start := func(ns string) func() {
		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.RunCollectionProfiler(workerCtx, q, ns, 50*time.Millisecond, nil) }()
		return func() {
			stop()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("worker shutdown")
			}
		}
	}
	waitReady := func(ns string, generation int64) *SliceProfile {
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			status, summary, reason, e := p.ReadSliceProfile(ctx, ns, slice)
			l.must(e)
			if status == "refused" {
				t.Fatal("unexpected refusal", reason)
			}
			if status == "ready" && summary.Generation == generation {
				return summary
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("automatic worker did not produce current profile")
		return nil
	}
	stop := start(ns)
	summary := waitReady(ns, 2)
	if !summary.Complete || len(summary.Collections) != 2 {
		t.Fatal("scope coverage")
	}
	for _, s := range summary.Collections {
		for _, f := range s.Fields {
			if f.Path == `$["old"]` || f.Path == `$["software"]` {
				t.Fatal("obsolete evidence survived coalesced rebuild")
			}
		}
	}
	status, evidence, err := p.ReadSliceEvidence(ctx, ns, slice)
	l.must(err)
	if status != "ready" || len(evidence) != 2 || evidence[0].Partition() != "" {
		t.Fatal("durable private evidence")
	}
	for _, e := range evidence {
		if e.Summary().Source.Snapshot != fmt.Sprintf("%s@%d", ns, summary.RawSnapshot) {
			t.Fatal("unbound durable evidence")
		}
	}
	var privateBytes int
	l.must(p.DB.QueryRowContext(ctx, `SELECT octet_length(merge_state) FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&privateBytes))
	report["private_merge_state_bytes_two_collections"] = privateBytes
	l.check("private_merge_state_persisted_separately_and_bound_to_public_generation")
	write(ns, "delete", []CollectionMutation{mutation("d", "id", 2, "")})
	status, evidence, err = p.ReadSliceEvidence(ctx, ns, slice)
	l.must(err)
	if status == "pending" && evidence != nil {
		t.Fatal("invalidated private evidence served")
	}
	summary = waitReady(ns, 3)
	if !summary.Complete || len(summary.Collections) != 1 || summary.Collections[0].Source.CollectionID != "c" {
		t.Fatal("deleted collection profile persisted")
	}
	stop()
	_, evidence, err = p.ReadSliceEvidence(ctx, ns, slice)
	l.must(err)
	if len(evidence) != 1 || evidence[0].Summary().Source.CollectionID != "c" {
		t.Fatal("deleted private state retained")
	}
	l.check("automatic_loop_profiles_new_writes_and_removes_deleted_schema_without_manual_trigger")
	base, err := soakBases(ctx, p, ns)
	l.must(err)
	rebuild := SliceMaintenancePlan{Namespace: ns, Operation: "profile-maintenance", Slice: slice, Base: base}
	l.must(p.StageSliceRebuild(ctx, q, rebuild, 1))
	l.must(p.AdoptSliceRebuild(ctx, rebuild, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, rebuild.Operation, 1)
	l.must(err)
	stop = start(ns)
	waitReady(ns, 4)
	stop()
	l.check("collection_maintenance_handles_empty_derivative_and_requeues_profile")
	raceNS := newDomain()
	write(raceNS, "race-source", []CollectionMutation{mutation("c", "id", 1, `{"before_race":1}`)})
	var beforeQueue, afterQueue time.Time
	l.must(p.DB.QueryRowContext(ctx, `SELECT queued_at FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, raceNS, slice).Scan(&beforeQueue))
	_, err = p.profileStep(ctx, q, raceNS, profileHooks{Result: func(*profileAttempt) {
		write(raceNS, "race-new", []CollectionMutation{mutation("c", "id", 2, `{"after_race":1}`)})
	}})
	l.must(err)
	status, summary, _, err = p.ReadSliceProfile(ctx, raceNS, slice)
	l.must(err)
	if status != "pending" || summary != nil {
		t.Fatal("stale generation advertised current")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT queued_at FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, raceNS, slice).Scan(&afterQueue))
	if !afterQueue.After(beforeQueue) {
		t.Fatal("stale hot slice did not yield its queue position")
	}
	stop = start(raceNS)
	waitReady(raceNS, 2)
	stop()
	l.check("concurrent_replacement_discards_stale_profile_and_preserves_new_work")
	crash := func(ns, phase string) {
		exe, e := os.Executable()
		l.must(e)
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestProfileCrashChild$", "-test.timeout=1m")
		cmd.Env = append(os.Environ(), "FILEPLANE_PROFILE_CRASH="+phase)
		cmd.Stdin = strings.NewReader(string(mustJSON(ns)))
		out, e := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(e, &exit) || exit.ExitCode() != 86 {
			t.Fatalf("crash child %s: %v %s", phase, e, out)
		}
	}
	// Real process death at claim and after terminal query response. A new worker
	// reuses the durable source/pin, without requiring a user to enqueue anything.
	for _, phase := range []string{"claimed", "result", "checkpoint"} {
		childNS := newDomain()
		write(childNS, "seed", []CollectionMutation{mutation("c", "id", 1, `{"crash_recovered":true}`)})
		crash(childNS, phase)
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, childNS).Scan(&count))
		if count != 1 {
			t.Fatal("crash lost source pin")
		}
		stop = start(childNS)
		waitReady(childNS, 1)
		stop()
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, childNS).Scan(&count))
		if count != 0 {
			t.Fatal("terminal recovered pin leaked")
		}
	}
	l.check("process_death_before_query_and_after_terminal_result_recovers_automatically")
	// Reproduce the wide fixture without narrowing its raw payload. Every body
	// has two copies of a 3-KiB value, like the preserved failed growth fixture.
	wideNS := newDomain()
	var wide []CollectionMutation
	var wideBaseline trino.Result
	wideBytes := 0
	for i := 0; i < 546; i++ {
		var pad strings.Builder
		for j := 0; j < 48; j++ {
			fmt.Fprintf(&pad, "%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%d", i, j))))
		}
		body := fmt.Sprintf(`{"owner":%q,"entries":[{"tag":"other","revision":"0"},{"tag":"other","revision":"1"}],"unselected_payload":%q}`, pad.String(), pad.String())
		wide = append(wide, mutation("c", fmt.Sprintf("wide-%04d", i), 1, body))
		wideBytes += len(body)
		c, _ := json.Marshal("c")
		b, _ := json.Marshal(body)
		wideBaseline.Rows = append(wideBaseline.Rows, []json.RawMessage{c, b})
	}
	write(wideNS, "wide-seed", wide)
	// Real process death after a committed partial page. Its cursor, evidence
	// and old snapshot pin must all survive; no page is counted twice on restart.
	crash(wideNS, "checkpoint")
	a, e := p.profileClaim(ctx, wideNS)
	l.must(e)
	if a == nil {
		t.Fatal("missing durable wide attempt")
	}
	a.Prefix = ""
	progress, _, e := restoreProfileProgress(a)
	l.must(e)
	if progress.Rows <= 0 || progress.Rows >= int64(len(wide)) {
		t.Fatal("wide read not paged", progress.Rows)
	}
	report["wide_first_checkpoint_rows"] = progress.Rows
	report["wide_first_checkpoint_bytes"] = len(a.Checkpoint)
	status, partial, _, e := p.ReadSliceProfile(ctx, wideNS, slice)
	l.must(e)
	if status != "pending" || partial != nil {
		t.Fatal("partial profile advertised complete")
	}
	// Lose the next terminal page before checkpointing it. Restart must replay
	// that page against the old cursor, not skip it or count it twice.
	crash(wideNS, "result")
	stop = start(wideNS)
	summary = waitReady(wideNS, 1)
	stop()
	want, e := profileResult(a, wideBaseline)
	l.must(e)
	gotJSON, _ := json.Marshal(summary)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Fatal("resumed wide profile differs from full independent stream")
	}
	_, states, e := p.ReadSliceEvidence(ctx, wideNS, slice)
	l.must(e)
	wantStates, e := decodeSliceEvidence(want, want.mergeState)
	l.must(e)
	gotPrivate, e := states[0].EncodePrivate()
	l.must(e)
	wantPrivate, e := wantStates[0].EncodePrivate()
	l.must(e)
	if string(gotPrivate) != string(wantPrivate) {
		t.Fatal("resumed sketches differ")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_attempts WHERE namespace=$1)+(SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1)`, wideNS).Scan(&count))
	if count != 0 {
		t.Fatal("wide checkpoint or pin leaked")
	}
	report["wide_raw_records"], report["wide_raw_body_bytes"] = len(wide), wideBytes
	l.check("wide_raw_profile_resumes_after_committed_page_process_death_with_identical_counts_fields_and_sketches")
	// Cross the former total-row cutoff, then die after a committed page and
	// after a terminal result. Resume must account for every record exactly once.
	largeNS := newDomain()
	var large []CollectionMutation
	for i := 0; i < 2049; i++ {
		body := fmt.Sprintf(`{"number":%d}`, i)
		if i == 2048 {
			body = `{"number":2048,"late_only":[{"name":"last"}]}`
		}
		large = append(large, mutation("c", fmt.Sprintf("stream-%05d", i), 1, body))
	}
	write(largeNS, "stream-seed", large)
	// Simulate an old worker's persisted total-budget refusal. The new worker
	// must automatically requeue it; no manual profile trigger or write is used.
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET status='refused',reason='profile total row or byte budget' WHERE namespace=$1`, largeNS)
	l.must(e)
	for i := 0; i < 16; i++ {
		worked, e := p.profileStep(ctx, q, largeNS, profileHooks{})
		l.must(e)
		if !worked {
			t.Fatal("stream worker did not advance")
		}
	}
	crash(largeNS, "checkpoint")
	a, e = p.profileClaim(ctx, largeNS)
	l.must(e)
	a.Prefix = ""
	progress, _, e = restoreProfileProgress(a)
	l.must(e)
	if progress.Rows != 1088 {
		t.Fatal("large checkpoint did not cross old cap", progress.Rows)
	}
	status, partial, _, e = p.ReadSliceProfile(ctx, largeNS, slice)
	l.must(e)
	if status != "pending" || partial != nil {
		t.Fatal("partial large profile advertised ready")
	}
	crash(largeNS, "result")
	stop = start(largeNS)
	summary = waitReady(largeNS, 2)
	stop()
	if !summary.Complete || len(summary.Collections) != 1 || summary.Collections[0].RecordsProfiled != int64(len(large)) {
		t.Fatal("large stream not completely profiled", summary)
	}
	found := false
	for _, f := range summary.Collections[0].Fields {
		found = found || f.Path == `$["late_only"][]["name"]`
	}
	if !found {
		t.Fatal("late field omitted")
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM qualification.file_profile_attempts WHERE namespace=$1)+(SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1)`, largeNS).Scan(&count))
	if count != 0 {
		t.Fatal("large stream attempt or pin leaked")
	}
	report["large_stream_records"], report["large_crash_checkpoint_rows"] = len(large), progress.Rows
	l.check("legacy_total_budget_refusal_requeues_automatically_and_2049_records_resume_after_two_process_deaths_with_late_field_coverage")
	// Oversized records are represented by a refusal sentinel, not filtered out
	// of a supposedly complete profile. Raw storage remains unchanged/retrievable.
	oversizeNS := newDomain()
	write(oversizeNS, "oversize", []CollectionMutation{mutation("c", "large", 1, `"`+strings.Repeat("x", profilePageBytes)+`"`)})
	_, e = p.profileStep(ctx, q, oversizeNS, profileHooks{})
	l.must(e)
	status, _, reason, e := p.ReadSliceProfile(ctx, oversizeNS, slice)
	l.must(e)
	if status != "refused" || reason != "profile record exceeds bounded page" {
		t.Fatal("oversize did not fail closed", status, reason)
	}
	l.check("oversized_profile_record_refuses_without_silent_omission")
	// A stopped submitter without a durable query ID is deliberately NOT inferred
	// terminal. This fixture retains its protected pin and reports uncertainty.
	uncertain := newDomain()
	write(uncertain, "seed", []CollectionMutation{mutation("c", "id", 1, "null")})
	crash(uncertain, "submitted")
	_, err = p.profileStep(ctx, q, uncertain, profileHooks{})
	if !errors.Is(err, ErrProfileUncertain) {
		t.Fatal("unsafe unknown-query recovery", err)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, uncertain).Scan(&count))
	if count != 1 {
		t.Fatal("unknown query unpinned")
	}
	report["uncertain_namespace"] = uncertain
	l.check("unknown_submission_retains_pin_and_never_publishes_false_coverage")
	// Split during a profile query's completion; retire parent work atomically,
	// enqueue only 16 children, and refuse publication of the parent evidence.
	splitNS := newDomain()
	var splitRecords []CollectionMutation
	for i := 0; i < 32; i++ {
		splitRecords = append(splitRecords, mutation("c", fmt.Sprintf("record-%d", i), 1, `{"split":1,"items":[{"name":"one","version":1},{"name":"two","version":2}]}`))
	}
	write(splitNS, "seed", splitRecords)
	_, err = p.profileStep(ctx, q, splitNS, profileHooks{Result: func(*profileAttempt) {
		base, e := soakBases(ctx, p, splitNS)
		l.must(e)
		s := SplitPlan{Namespace: splitNS, Operation: "split", Tenant: "a", Version: 1, Base: base}
		l.must(p.StageSplit(ctx, q, s, 1))
		l.must(p.AdoptSplit(ctx, s, 1))
		_, e = p.CloseLifecycleOperation(ctx, splitNS, "split", 1)
		l.must(e)
	}})
	l.must(err)
	_, _, _, err = p.ReadSliceProfile(ctx, splitNS, slice)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("retired parent evidence remains", err)
	}
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending'`, splitNS).Scan(&count))
	if count != 16 {
		t.Fatal("split queue fanout", count)
	}
	stop = start(splitNS)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='ready'`, splitNS).Scan(&count))
		if count == 16 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stop()
	if count != 16 {
		t.Fatal("children not automatically profiled", count)
	}
	l.check("split_invalidates_parent_profile_and_automatically_builds_bounded_children")
	// No concurrent writers in this fixture. Assemble one collection node from
	// the 16 current persisted children, not raw data. Empty children are explicit
	// only after their complete slice scan proves this collection is absent.
	var children []*jsonprofile.Evidence
	limits := jsonprofile.DefaultLimits()
	limits.Fields = 64
	limits.MetadataBytes = 32 << 10
	limits.Records = 1024
	for _, digit := range "0123456789abcdef" {
		prefix := string(digit)
		childSlice := routeSlice("a", prefix)
		status, s, _, e := p.ReadSliceProfile(ctx, splitNS, childSlice)
		l.must(e)
		if status != "ready" || !s.Complete || s.RouteVersion != 2 {
			t.Fatal("child coverage")
		}
		_, states, e := p.ReadSliceEvidence(ctx, splitNS, childSlice)
		l.must(e)
		if len(states) == 1 {
			if states[0].Partition() != prefix || states[0].Summary().Source.CollectionID != "c" {
				t.Fatal("child scope")
			}
			children = append(children, states[0])
		} else if len(states) == 0 {
			empty, e := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, Slice: childSlice, Snapshot: fmt.Sprintf("%s@%d", splitNS, s.RawSnapshot)}, limits)
			l.must(e)
			state, e := empty.Evidence(prefix)
			l.must(e)
			children = append(children, state)
		} else {
			t.Fatal("unexpected child collection")
		}
	}
	root, e := jsonprofile.Aggregate(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, Slice: "catalog-root", Snapshot: "fixture-stable-route-2"}, "", children)
	l.must(e)
	card := root.Summary()
	if !card.Complete || card.RecordsProfiled != 32 {
		t.Fatal("aggregate coverage/count")
	}
	for _, f := range card.Fields {
		if f.Path == `$["split"]` && (f.DistinctEstimate != 1 || f.Documents != 32) {
			t.Fatal("overlap double counted")
		}
		if f.Path == `$["items"][]["name"]` && (f.DistinctEstimate != 2 || len(f.ArrayAncestors) != 1 || f.ArrayAncestors[0] != `$["items"]`) {
			t.Fatal("array metadata lost")
		}
	}
	rootBytes, e := root.EncodePrivate()
	l.must(e)
	report["aggregate_persisted_children"] = 16
	report["aggregate_records"] = card.RecordsProfiled
	report["aggregate_private_bytes"] = len(rootBytes)
	l.check("merge_16_persisted_split_children_preserves_overlap_cardinality_and_array_ancestry")
	// Exercise the actual binary used by Compose, not only an in-process loop.
	workerNS := newDomain()
	workerCtx, killWorker := context.WithCancel(ctx)
	defer killWorker()
	worker := exec.CommandContext(workerCtx, "/profile-worker")
	worker.Env = append(os.Environ(), "FILEPLANE_NAMESPACE="+workerNS)
	l.must(worker.Start())
	write(workerNS, "seed", []CollectionMutation{mutation("c", "id", 1, `{"worker_process":true}`)})
	waitReady(workerNS, 1)
	l.must(worker.Process.Signal(os.Interrupt))
	l.must(worker.Wait())
	report["worker_namespace"] = workerNS
	l.check("compose_worker_binary_processes_publications_and_shuts_down_cleanly")
	// Simulate a pre-codec summary: readers refuse it for aggregation, while
	// the assigned automatic worker upgrades one indexed legacy job at a time.
	_, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET merge_state=NULL WHERE namespace=$1 AND slice=$2`, workerNS, slice)
	l.must(err)
	_, _, err = p.ReadSliceEvidence(ctx, workerNS, slice)
	if !errors.Is(err, jsonprofile.ErrEvidence) {
		t.Fatal("legacy evidence admitted", err)
	}
	stop = start(workerNS)
	waitReady(workerNS, 2)
	stop()
	_, evidence, err = p.ReadSliceEvidence(ctx, workerNS, slice)
	l.must(err)
	if len(evidence) != 1 {
		t.Fatal("automatic legacy merge upgrade missing")
	}
	l.check("legacy_summary_upgrade_is_automatic_indexed_and_fails_closed_until_rebuilt")
}
