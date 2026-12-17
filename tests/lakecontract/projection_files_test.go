package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeProjectionFilesReuseAndReclamation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("local bucket/control gate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, control, _, _, collection := projectedQueueFixture(t)
	meter := newSchemaBucketMeter(t)
	spillRoot := t.TempDir()
	var peakSpill atomic.Int64
	sampleSpill := func() {
		var bytes int64
		_ = filepath.WalkDir(spillRoot, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				if info, e := d.Info(); e == nil {
					bytes += info.Size()
				}
			}
			return nil
		})
		for previous := peakSpill.Load(); bytes > previous; previous = peakSpill.Load() {
			if peakSpill.CompareAndSwap(previous, bytes) {
				break
			}
		}
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		timer := time.NewTicker(20 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case <-stop:
				return
			case <-timer.C:
				sampleSpill()
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	openBase := recordOpenerEndpoints(warehouse, lakeTestCatalogEndpoint(), meter.server.URL)
	threads := 2
	opener := func(ctx context.Context) (*sql.DB, error) {
		db, err := openBase(ctx)
		if err != nil {
			return nil, err
		}
		spill, err := os.MkdirTemp(spillRoot, "engine-")
		if err != nil {
			db.Close()
			return nil, err
		}
		if _, err = db.ExecContext(ctx, fmt.Sprintf("SET memory_limit='256MiB'; SET threads=%d; SET max_temp_directory_size='512MiB'; SET temp_directory='", threads)+strings.ReplaceAll(spill, "'", "''")+"'"); err != nil {
			db.Close()
			return nil, err
		}
		return db, nil
	}
	store, err := lakerecords.New(opener, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	store, err = store.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	store = store.WithSubtreeProjections()
	store = projectionPublisherFixture(t, store, meter.server.URL)
	var takeSparkCalls func() map[string]int
	if endpoint := os.Getenv("LAKE_SPARK_TEST_URL"); endpoint != "" {
		var observed *httptest.Server
		observed, takeSparkCalls = sparkProjectionRecorder(t, endpoint)
		store, err = store.WithSparkPreparation(observed.URL, os.Getenv("COLLECTION_SPARK_PREPARATION_TOKEN"))
		if err != nil {
			t.Fatal(err)
		}
	}

	load := lakeQueryLoader(t, warehouse)
	store, err = store.WithPublicationSnapshotLoader(load)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	write := func(id string, n int) {
		publishQueue(t, a, newQueueWrite(t, a, collection, id, fmt.Sprintf(`{"n":%d,"a":[{"x":"yes"}]}`, n)))
	}
	type member struct{ version, location, source string }
	type publication struct {
		root       string
		files      map[string]member
		cut        lakerecords.QueryCut
		elapsed    time.Duration
		dispatched map[string]int
	}
	wantIdentityProof := "disjoint-unit-id-ranges-v1"
	build := func() publication {
		t.Helper()
		started := time.Now()
		for turn := 0; turn < 128; turn++ {
			if _, err := control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
				t.Fatal(err)
			}
			worked, err := a.ProjectionArtifactStep(ctx, reader)
			if errors.Is(err, schemacatalog.ErrPending) {
				continue
			}
			if err != nil {
				t.Fatal("artifact publication", err)
			}
			if !worked {
				break
			}
			if turn == 127 {
				t.Fatal("artifact queue did not drain")
			}
		}
		var p publication
		p.files = map[string]member{}
		var count int
		if err := control.QueryRowContext(ctx, `SELECT location,file_count FROM lake_admission.projection_artifacts WHERE namespace=$1`, warehouse).Scan(&p.root, &count); err != nil || count < 1 {
			t.Fatal("not a manifest", count, err)
		}
		// This fixture's independent single-record writes produce disjoint exact
		// ranges, including post-delete empty units. Proof must survive reuse;
		// checking it is control-only and must not change the bucket I/O gate.
		var identityProof string
		if err := control.QueryRowContext(ctx, `SELECT record_identity_validation FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, warehouse, p.root).Scan(&identityProof); err != nil || identityProof != wantIdentityProof {
			t.Fatal("missing cross-unit identity proof", identityProof, err)
		}
		rows, err := control.QueryContext(ctx, `SELECT f.unit_id,f.unit_version,f.location,convert_from(r.value,'UTF8')::jsonb->>'Path'
FROM lake_admission.projection_artifact_files f JOIN lake_admission.schema_inventory_heads h ON h.namespace=f.namespace AND h.scope LIKE '%:projection'
JOIN lake_admission.schema_inventory_rows r ON r.build=h.build AND r.kind='unit' AND r.key=f.unit_id
WHERE f.namespace=$1 AND f.root_location=$2 ORDER BY f.ordinal`, warehouse, p.root)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id string
			var m member
			if err = rows.Scan(&id, &m.version, &m.location, &m.source); err != nil {
				t.Fatal(err)
			}
			p.files[id] = m
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil || len(p.files) != count {
			t.Fatal("file coverage", len(p.files), count, err)
		}
		p.cut, err = reader.Capture(ctx, collection.TenantID, []string{collection.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reader.ReleaseCut(context.Background(), p.cut) })
		p.elapsed = time.Since(started)
		if takeSparkCalls != nil {
			p.dispatched = takeSparkCalls()
		}
		return p
	}
	cat := lakerecords.QueryCatalog{Tenant: collection.TenantID, Collections: map[string]lakerecords.QueryCollection{collection.CollectionID: {Fields: map[string]lakerecords.QueryField{"n": {Path: []string{"n"}, Type: "integer"}, "x": {Array: []string{"a"}, Path: []string{"x"}, Type: "string"}}}}}
	plan := lakerecords.QueryPlan{Collection: collection.CollectionID, Output: "left", Mode: "sum", SumField: "n", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "x", `"yes"`)}}
	totals, err := lakerecords.NewQueryReader(a, load, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, UsePublishedFieldContracts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer totals.Close()
	// Check before the next projection build. A scan after rebuilding would
	// conceal a lost mutation or an incorrect retry of the signed delta.
	checkTotal := func(count int64, sum string) {
		t.Helper()
		cut, err := totals.Capture(ctx, collection.TenantID, []string{collection.CollectionID}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer totals.ReleaseCut(context.Background(), cut)
		q := lakerecords.QueryPlan{Version: queryspec.JoinTreeV1, Collection: collection.CollectionID, Output: collection.CollectionID, Mode: "sum", SumField: "n"}
		out, err := totals.Execute(ctx, cut, cat, q, lakerecords.QueryLimits{Rows: 100, Bytes: 4096})
		if err != nil || out.Count != count || out.Sum == nil || *out.Sum != sum || out.Strategy != "pinned_integer_total" {
			t.Fatal("snapshot total", out, err)
		}
	}
	check := func(p publication, count int64, sum string) {
		t.Helper()
		out, err := reader.Execute(ctx, p.cut, cat, plan, lakerecords.QueryLimits{Rows: 100, Bytes: 4096})
		if err != nil || out.Count != count || out.Sum == nil || *out.Sum != sum || out.Strategy != "pinned_typed_array_artifact" {
			t.Fatal("exact manifest answer", out, err)
		}
	}
	verifyReuse := func(before, after publication) int {
		t.Helper()
		unchanged := 0
		traffic := meter.snapshot()
		for id, old := range before.files {
			next, ok := after.files[id]
			if !ok || next.version != old.version {
				continue
			}
			unchanged++
			if old.location != next.location {
				t.Fatal("unchanged unit rewritten", id)
			}
			for _, location := range []string{old.source, old.location} {
				u, err := url.Parse(location)
				if err != nil {
					t.Fatal(err)
				}
				path := "/" + u.Host + u.Path
				meter.mu.Lock()
				requests := meter.requests[path]
				meter.mu.Unlock()
				if traffic[path] != 0 || requests != 0 {
					t.Fatalf("unchanged unit reread: requests=%d bytes=%d", requests, traffic[path])
				}
			}
		}
		if after.dispatched != nil {
			changed := 0
			for id, unit := range after.files {
				key := id + ":" + unit.version
				expected := 1
				if previous, found := before.files[id]; found && previous.version == unit.version {
					expected = 0
				}
				if calls := after.dispatched[key]; calls != expected {
					t.Fatalf("unit %s dispatched %d times, expected %d", id, calls, expected)
				}
				changed += expected
			}
			if changed == 0 || changed != len(after.dispatched) {
				t.Fatal("Spark request contained missing or extra units", changed, len(after.dispatched))
			}
			t.Logf("SPARK_EXACT_COVERAGE changed_units=%d reused_without_dispatch=%d", changed, unchanged)
		}

		meter.mu.Lock()
		var requests int64
		for _, n := range meter.requests {
			requests += n
		}
		meter.mu.Unlock()
		var bytes int64
		for _, n := range traffic {
			bytes += n
		}
		t.Logf("REUSE unchanged_units=%d rewritten=0 unchanged_source_or_output_requests=0 total_bucket_requests=%d response_bytes=%d preparation_ms=%d", unchanged, requests, bytes, after.elapsed.Milliseconds())
		return unchanged
	}
	for i := 1; i <= 3; i++ {
		write(fmt.Sprint(i), i)
	}
	old := build()
	check(old, 3, "6")
	checkTotal(3, "6")
	write("1", 101)
	checkTotal(3, "106")
	meter.reset()
	small := build()
	smallUnchanged := verifyReuse(old, small)
	if smallUnchanged < 1 {
		t.Fatal("no reusable units")
	}
	check(small, 3, "106")
	check(old, 3, "6")
	for i := 4; i <= 30; i++ {
		write(fmt.Sprint(i), i)
	}
	checkTotal(30, "565")
	large := build()
	check(large, 30, "565")
	write("1", 201)
	meter.reset()
	current := build()
	largeUnchanged := verifyReuse(large, current)
	if largeUnchanged < 10*smallUnchanged {
		t.Fatal("unchanged population did not grow tenfold", smallUnchanged, largeUnchanged)
	}
	check(current, 30, "665")
	check(large, 30, "565")
	check(old, 3, "6")
	if raw, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				t.Log("whole test cumulative RSS including setup", line)
			}
		}
	}
	sampleSpill()
	t.Logf("sampled_peak_engine_temp_bytes=%d interval_ms=20 publication_backlog_target=0", peakSpill.Load())
	var pending int
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND requested>completed`, warehouse).Scan(&pending); err != nil || pending != 0 {
		t.Fatal("publication backlog", pending, err)
	}
	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/lake-compact"
	}
	command, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{Binary: binary, Catalog: lakeTestCatalogEndpoint() + "/catalog", Warehouse: warehouse, Namespace: "generic", Env: []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + meter.server.URL, "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(), "LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey()}}, load)
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	if worked, err := a.ProjectionArtifactReclamationStep(ctx, command); err != nil || worked {
		t.Fatal("pinned/shared files eligible for deletion", worked, err)
	}
	for _, p := range []publication{old, small, large} {
		if err := reader.ReleaseCut(ctx, p.cut); err != nil {
			t.Fatal(err)
		}
	}
	reclaimed := 0
	meter.reset()
	for turn := 0; turn < 128; turn++ {
		worked, err := a.ProjectionArtifactReclamationStep(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
		reclaimed++
		if turn == 127 {
			t.Fatal("reclamation did not drain")
		}
	}
	if reclaimed < 3 {
		t.Fatal("superseded roots not physically reclaimed", reclaimed)
	}
	meter.mu.Lock()
	var maintenanceRequests int64
	for _, n := range meter.requests {
		maintenanceRequests += n
	}
	meter.mu.Unlock()
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifact_objects o WHERE namespace=$1 AND state IN ('reclaim','deleting') AND NOT EXISTS(SELECT 1 FROM lake_admission.projection_artifact_files f WHERE f.namespace=o.namespace AND f.location=o.location)`, warehouse).Scan(&pending); err != nil || pending != 0 {
		t.Fatal("reclamation backlog", pending, err)
	}
	t.Logf("maintenance_bucket_requests=%d eligible_reclamation_backlog=%d", maintenanceRequests, pending)
	check(current, 30, "665")
	if err := reader.ReleaseCut(ctx, current.cut); err != nil {
		t.Fatal(err)
	}
	t.Logf("MULTIFILE_RESULT small_unchanged=%d large_unchanged=%d reclaimed_objects=%d exact_current_and_historical=true warehouse=%s", smallUnchanged, largeUnchanged, reclaimed, warehouse)
	// Two multi-record commits produce interleaved ranges, defeating the range
	// proof while preserving uniqueness through exact native mutation ancestry.
	// One writer thread keeps a small batch in one file instead of splitting it
	// into disjoint singleton files. This is a semantic arm, not a timing arm.
	threads = 1
	for _, ids := range [][]string{{"a", "m", "x", "z"}, {"b", "y"}} {
		var writes []lakerecords.Write
		for _, id := range ids {
			writes = append(writes, newQueueWrite(t, a, collection, id, `{"n":1,"a":[{"x":"yes"}]}`))
		}
		publishQueue(t, a, writes...)
	}
	wantIdentityProof = "verified-merge-lineage-v1"
	interleaved := build()
	check(interleaved, 36, "671")
	write("a", 11)
	replaced := build()
	check(replaced, 36, "681")
	deleted := newQueueWrite(t, a, collection, "b", "")
	deleted.Delete = true
	publishQueue(t, a, deleted)
	checkTotal(35, "680")
	meter.reset()
	latest := build()
	if takeSparkCalls != nil {
		verifyReuse(replaced, latest)
	}
	check(latest, 35, "680")
	check(interleaved, 36, "671")
	// Fail only this fixture's proof checkpoint after the native commit, then
	// reconstruct the publisher. Recovery must use the saved parent and verify
	// the same committed records, not relabel the result as a new starting point.
	constraint := fmt.Sprintf("lineage_fault_%d", time.Now().UnixNano())
	if _, err = control.ExecContext(ctx, `ALTER TABLE lake_admission.record_identity_sources ADD CONSTRAINT `+constraint+` CHECK(namespace <> '`+strings.ReplaceAll(warehouse, "'", "''")+`') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	clearFault := func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if _, err := control.ExecContext(cleanup, `ALTER TABLE lake_admission.record_identity_sources DROP CONSTRAINT IF EXISTS `+constraint); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(clearFault)
	recoveryWrite := newQueueWrite(t, a, collection, "y", `{"n":3,"a":[{"x":"yes"}]}`)
	if _, err = a.Submit(ctx, []lakerecords.Write{recoveryWrite}); err != nil {
		t.Fatal(err)
	}
	if worked, fault := a.Step(ctx); !worked || fault == nil || !strings.Contains(fault.Error(), constraint) {
		t.Fatal("did not reach post-commit identity checkpoint fault", worked, fault)
	}
	if raw, err := store.Get(ctx, recoveryWrite.Key); err != nil || string(raw.Raw) != string(recoveryWrite.Raw) {
		t.Fatal("fault did not occur after raw commit", raw, err)
	}
	clearFault()
	resumed, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp() WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	if worked, err := resumed.Step(ctx); err != nil || !worked {
		t.Fatal("lineage checkpoint recovery", worked, err)
	}
	checkTotal(35, "682")
	t.Log("INTEGER_TOTALS_EXACT initial=true replace=true insert=true delete=true recovery=true")
	recovered := build()
	check(recovered, 35, "682")
	check(latest, 35, "680")
	var proofs, attempts int
	if err = control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.record_identity_sources WHERE namespace=$1),(SELECT count(*) FROM lake_admission.record_identity_writes WHERE namespace=$1)`, warehouse).Scan(&proofs, &attempts); err != nil || proofs != 1 || attempts != 0 {
		t.Fatal("unbounded/undrained identity state", proofs, attempts, err)
	}
	t.Logf("IDENTITY_LINEAGE interleaved=true replacement=true deletion=true historical=true checkpoint_recovery=true current_proofs=%d pending_bases=%d", proofs, attempts)
}

// Observe the exact source units sent to Spark independently of the published
// file list. The direct bucket proxy only sees API-side traffic.
func sparkProjectionRecorder(t *testing.T, endpoint string) (*httptest.Server, func() map[string]int) {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(target)
	var mu sync.Mutex
	calls := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var tasks []string
		body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
		if err != nil || json.Unmarshal(body, &tasks) != nil {
			http.Error(w, "invalid Spark request", http.StatusBadRequest)
			return
		}
		for _, wire := range tasks {
			var task struct {
				Unit struct{ Unit struct{ ID, Version string } }
			}
			if err := json.Unmarshal([]byte(wire), &task); err != nil || task.Unit.Unit.ID == "" || task.Unit.Unit.Version == "" {
				http.Error(w, "invalid Spark unit", http.StatusBadRequest)
				return
			}
			mu.Lock()
			calls[task.Unit.Unit.ID+":"+task.Unit.Unit.Version]++
			mu.Unlock()
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		reverse.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server, func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := calls
		calls = map[string]int{}
		return out
	}
}
