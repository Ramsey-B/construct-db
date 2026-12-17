package lakerecords

// The complete candidate, not the old compiler-only screen. Every compiled arm
// captures real published roots, performs actual index admission, executes and
// releases its cut. Native SQL uses the identical immutable prepared files.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/testutil/querywork"
)

func completeCostIndexes(t *testing.T, ctx context.Context, f *preparedDecisionFixture) {
	t.Helper()
	load, err := indexCostLoader(ctx, f.namespace)
	if err != nil {
		t.Fatal(err)
	}
	config := completeQueryMaintenanceConfig(f.namespace)
	config.Observe = func(_ MaintenanceJob, wire []byte, err error) {
		t.Logf("complete_cost_maintenance namespace=%s success=%t report=%s", f.namespace, err == nil, strings.TrimSpace(string(wire)))
		if !json.Valid(wire) {
			t.Error("missing maintenance accounting")
		}
	}
	m, err := NewMaintenanceCommand(config, load)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var snapshots []TableSnapshot
	for i := 0; i < 16; i++ {
		for _, suffix := range []string{"", "_p"} {
			name := fmt.Sprintf("occurrences_v4_s%04x%s", i, suffix)
			if suffix != "" {
				for turn := 1; ; turn++ {
					if turn > 64 {
						t.Fatal("posting maintenance did not drain", name)
					}
					base, err := load(ctx, name)
					if err != nil {
						t.Fatal(err)
					}
					if base.SnapshotID == 0 {
						break
					} // Empty shard; inventory still counts it.
					out, err := f.admission.CompactFieldValueTable(ctx, name, load, m, true)
					if err != nil {
						t.Fatal("posting maintenance", err)
					}
					if !out.Active {
						t.Fatal("posting maintenance not admitted", name)
					}
					if out.Outcome.Noop {
						break
					}
				}
			}
			s, err := load(ctx, name)
			if err != nil {
				t.Fatal(err)
			}
			snapshots = append(snapshots, s)
		}
	}
	client := s3.New(s3.Options{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("count-task-test", "count-task-local-test", ""), BaseEndpoint: aws.String("http://objects:9000"), UsePathStyle: true})
	objects, err := indexCostObjectInventory(ctx, client, snapshots)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("complete_cost_index_storage namespace=%s retained=%s", f.namespace, mustJSON(objects))
}

func completeCostSources(t *testing.T, ctx context.Context, f *preparedDecisionFixture, native *trino.Client) (map[string]map[string]string, string, int) {
	t.Helper()
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sources := map[string]map[string]string{"duckdb": {}, "trino": {}}
	var proof []string
	files := 0
	for _, name := range []string{"assets", "people", "teams"} {
		s := cut.tables[name]
		if s.projectionArtifact == nil {
			t.Fatal("no published artifact", name)
		}
		a := s.projectionArtifact
		rows, err := db.QueryContext(ctx, "SELECT location,row_count FROM read_parquet(?) ORDER BY ordinal", a.Location)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		counts := map[string]int64{}
		for rows.Next() {
			var path string
			var count int64
			if err = rows.Scan(&path, &count); err != nil {
				t.Fatal(err)
			}
			if _, exists := counts[path]; exists {
				t.Fatal("duplicate manifest file")
			}
			counts[path] = count
			paths = append(paths, bulkSQLLiteral(path))
			proof = append(proof, fmt.Sprintf("%s:%s:%d", name, path, count))
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil || int64(len(paths)) != a.FileCount {
			t.Fatal("manifest inventory", err)
		}
		physical, _ := tableName(jsonprofile.Collection{TenantID: "tenant", CollectionID: name})
		prepared, binding, err := f.remote.lookupPrepared(ctx, cut, name, trino.TableName{Catalog: "lake", Schema: f.namespace, Table: physical})
		if err != nil || prepared == nil || binding == nil {
			t.Fatal("native binding", err)
		}
		if err = f.remote.verifyPrepared(ctx, *binding); err != nil {
			t.Fatal(err)
		}
		inventory, err := native.Query(ctx, fmt.Sprintf("SELECT file_path,record_count FROM lake.%s.\"%s$files\"", f.namespace, binding.Table))
		if err != nil || len(inventory.Rows) != len(paths) {
			t.Fatal("native inventory", err)
		}
		for _, row := range inventory.Rows {
			var path string
			var count int64
			if len(row) != 2 || json.Unmarshal(row[0], &path) != nil || json.Unmarshal(row[1], &count) != nil {
				t.Fatal("invalid native file")
			}
			want, ok := counts[path]
			if !ok || want != count {
				t.Fatal("native and compiled files differ")
			}
			delete(counts, path)
		}
		if len(counts) != 0 {
			t.Fatal("native files incomplete")
		}
		sources["duckdb"][name] = "read_parquet([" + strings.Join(paths, ",") + "])"
		sources["trino"][name] = fmt.Sprintf("lake.%s.%s FOR VERSION AS OF %d", f.namespace, binding.Table, binding.Snapshot)
		files += len(paths)
		t.Logf("complete_cost_layout namespace=%s collection=%s artifact=%s binding=%s", f.namespace, name, mustJSON(a), mustJSON(binding))
	}
	sort.Strings(proof)
	return sources, hashString(strings.Join(proof, "\n")), files
}

func completeCostArm(t *testing.T, parent context.Context, f *preparedDecisionFixture, native, protected *trino.Client, sources map[string]string, proof, engine, mode, kind string, files, repetition int, copies int64) float64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	meter := &querywork.Meter{}
	ctx = WithQueryDBObserver(ctx, meter.Connection)
	ctx = WithQueryStatementObserver(ctx, meter.Statement)
	var diagnosticIDs []string
	diagnose := os.Getenv("QUERY_SCAN_DIAGNOSTIC_TEST") == "1" || os.Getenv("QUERY_AGGREGATE_DIAGNOSTIC_TEST") == "1"
	if diagnose {
		ctx = WithQueryStatementObserver(ctx, func(id string, err error) {
			meter.Statement(id, err)
			if id != "" {
				diagnosticIDs = append(diagnosticIDs, id)
			}
		})
	}
	phases := map[string]int{}
	phaseSeconds := map[string]float64{}
	ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) {
		if e.End {
			phases[e.Phase]++
			phaseSeconds[e.Phase] += e.Elapsed.Seconds()
		}
	})
	started := time.Now()
	var runErr error
	exact, complete := false, false
	if mode == "native" {
		var rows []nativeBaselineRow
		statement := nativeBaselineSQL(engine, kind, sources)
		if engine == "duckdb" {
			db, err := completeQueryReaderOpen(ctx)
			if err != nil {
				t.Fatal(err)
			}
			done := meter.Connection(db, "native")
			rows, runErr = nativeBaselineRead(ctx, db, statement)
			done()
			runErr = errors.Join(runErr, db.Close())
		} else {
			r, err := native.Query(ctx, statement)
			meter.Statement(r.ID, err)
			if diagnose && r.ID != "" {
				diagnosticIDs = append(diagnosticIDs, r.ID)
			}
			runErr = err
			for _, row := range r.Rows {
				if len(row) != 4 {
					runErr = errors.Join(runErr, ErrEvidence)
					break
				}
				var decoded nativeBaselineRow
				for i, ptr := range []any{&decoded.State, &decoded.Label, &decoded.Count, &decoded.Sum} {
					runErr = errors.Join(runErr, json.Unmarshal(row[i], ptr))
				}
				rows = append(rows, decoded)
			}
		}
		runErr = errors.Join(runErr, nativeBaselineCheck(rows, copies, kind))
		exact, complete = runErr == nil, runErr == nil
	} else {
		// Fresh engine per arm, reuse only within this request for seed/join/final.
		load, err := indexCostLoader(ctx, f.namespace)
		if err != nil {
			t.Fatal(err)
		}
		r, err := NewQueryReader(f.admission, f.load, QueryReaderOptions{ProtectCuts: true, UsePublishedFieldContracts: true, ReuseEngine: true, PostingLoad: load, Open: completeQueryReaderOpen})
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		cat, plan, err := completeQueryCatalogPlan(kind)
		if err != nil {
			t.Fatal(err)
		}
		cut, err := r.Capture(ctx, cat.Tenant, []string{"assets", "people", "teams"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var out QueryResult
		if engine == "duckdb" {
			out, runErr = r.Execute(ctx, cut, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
		} else {
			remote, err := NewTrinoQueryReader(r, protected)
			if err != nil {
				t.Fatal(err)
			}
			out, runErr = remote.Execute(ctx, cut, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
		}
		release, stop := context.WithTimeout(context.Background(), 5*time.Second)
		runErr = errors.Join(runErr, r.ReleaseCut(release, cut))
		stop()
		expected := copies
		if kind == "field_selective" {
			expected = 1
		}
		runErr = errors.Join(runErr, decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, expected, kind == "groups"))
		exact, complete = runErr == nil, out.Complete
	}
	elapsed := time.Since(started).Seconds()
	diagnostic, stop := context.WithTimeout(context.Background(), 5*time.Second)
	work, workErr := meter.Take(diagnostic, "http://trino:8080")
	stop()
	for _, id := range diagnosticIDs {
		captureScanDiagnostic(t, id, mode, kind, repetition, copies)
	}
	var httpBytes, trinoBytes int64
	for _, v := range work.DuckDB {
		httpBytes += v.BodyBytes
	}
	for _, v := range work.Trino {
		if !strings.HasSuffix(v.PhysicalInputDataSize, "B") {
			workErr = errors.Join(workErr, ErrEvidence)
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSuffix(v.PhysicalInputDataSize, "B"), 10, 64)
		if err != nil || n < 0 {
			workErr = errors.Join(workErr, ErrEvidence)
		}
		trinoBytes += n
	}
	t.Logf("complete_cost_query %s", mustJSON(map[string]any{"engine": engine, "mode": mode, "kind": kind, "copies": copies, "files": files, "repetition": repetition, "proof": proof, "seconds": elapsed, "exact": exact, "complete": complete, "accounting_complete": workErr == nil, "http_bytes": httpBytes, "trino_physical_bytes": trinoBytes, "phases": phases, "phase_seconds": phaseSeconds, "work": work, "error": preparedDecisionError(runErr)}))
	if runErr != nil || workErr != nil || !exact || !complete || elapsed >= 20 {
		t.Fatal("complete comparison arm", preparedDecisionError(errors.Join(runErr, workErr)))
	}
	if mode == "compiled" && kind == "field_selective" && (phases["posting_selection_admitted"] != 1 || phases["posting_join_selection_admitted"] != 2 || work.DuckDB["posting_seed"].Connections != 1 || work.DuckDB["posting_join"].Connections != 1) {
		t.Fatal("selective candidate not completely admitted", phases)
	}
	if engine == "trino" && len(work.Trino) == 0 || engine == "duckdb" && len(work.DuckDB) == 0 {
		t.Fatal("missing execution accounting")
	}
	return elapsed
}

func TestCompleteQueryCost(t *testing.T) {
	if os.Getenv("QUERY_COMPLETE_COST_TEST") != "1" {
		t.Skip("explicit complete frozen comparison")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	client, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err == nil {
		client, err = client.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	// Bare native SQL is an offline baseline over the separately pinned immutable
	// fixture, not a protected application query. Keep its read-only client
	// separate; never relax queued registration on the actual application reader.
	native, err := trino.New("http://trino:8080")
	if err == nil {
		native, err = native.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	resume := os.Getenv("QUERY_COMPLETE_COST_RESUME")
	layout := os.Getenv("QUERY_COMPLETE_COST_REPUBLISH")
	if os.Getenv("QUERY_COMPLETE_COST_LAYOUT") != "" {
		t.Fatal("retired layout-specific switch; use QUERY_COMPLETE_COST_REPUBLISH=1 with the current physical policy")
	}
	if layout != "" && (layout != "1" || resume != "" || os.Getenv("QUERY_COMPLETE_COST_CHECKPOINT") != "") {
		t.Fatal("invalid/conflicting retained-source republication comparison")
	}
	t.Logf("complete_cost_physical_policy=%s", projectionPhysicalLayoutVersion)
	var checkpoint []querywork.CompleteCostRung
	if wire := os.Getenv("QUERY_COMPLETE_COST_CHECKPOINT"); wire != "" {
		checkpoint, err = querywork.CompleteCostCheckpoint([]byte(wire))
		if err != nil || resume != "" {
			t.Fatal("invalid/conflicting continuation", err)
		}
	}
	if resume != "" && !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(resume) {
		t.Fatal("invalid smallest-rung resume namespace")
	}
	for rung, copies := range []int64{8192, 32768, 131072} {
		namespace := fmt.Sprintf("complete_query_%d", time.Now().UnixNano())
		if rung == 0 && resume != "" {
			namespace = resume
		}
		if checkpoint != nil {
			namespace = checkpoint[rung].Namespace
		}
		if layout != "" {
			namespace = []string{"complete_query_1794511928164884987", "complete_query_1794518939730685668", "complete_query_1794519188213503962"}[rung]
		}
		t.Logf("complete_cost_rung copies=%d namespace=%s", copies, namespace)
		started := time.Now()
		if layout != "" || checkpoint != nil || rung == 0 && resume != "" {
			verifyCompleteQuerySource(t, ctx, namespace, copies)
		} else {
			prepareCompleteQuerySource(t, ctx, namespace, copies)
		}
		f, err := openPreparedDecisionSource(ctx, namespace, "", namespace, true, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.Close)
		if layout != "" {
			// Reuse raw/index data, never earlier query measurements. Normal
			// publication rebuilds incompatible units and reuses compatible ones.
			res, err := f.control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=requested+1,ready_at=clock_timestamp() WHERE namespace=$1 AND requested=completed`, namespace)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 3 {
				t.Fatal("expected three idle derivations", n, err)
			}
		}
		if checkpoint != nil && checkpoint[rung].QueryArms == 36 {
			_, proof, files := completeCostSources(t, ctx, f, native)
			if proof != checkpoint[rung].Proof {
				t.Fatal("completed-rung files changed; cannot reuse measurements")
			}
			t.Logf("complete_cost_checkpoint copies=%d namespace=%s proof=%s files=%d reused_arms=36 verification_seconds=%.6f", copies, namespace, proof, files, time.Since(started).Seconds())
			f.Close()
			continue
		}
		if _, err = f.prepare(ctx); err != nil {
			t.Fatal(err)
		}
		prepareCompleteQueryIndexes(t, ctx, f)
		completeCostIndexes(t, ctx, f)
		sources, proof, files := completeCostSources(t, ctx, f, native)
		t.Logf("complete_cost_preparation copies=%d seconds=%.6f files=%d proof=%s", copies, time.Since(started).Seconds(), files, proof)
		for repetition := 0; repetition < 3; repetition++ {
			engines := []string{"duckdb", "trino"}
			if (rung+repetition)%2 != 0 {
				engines[0], engines[1] = engines[1], engines[0]
			}
			for _, engine := range engines {
				for _, kind := range []string{"sum", "groups", "field_selective"} {
					modes := []string{"native", "compiled"}
					if (rung+repetition)%2 != 0 {
						modes[0], modes[1] = modes[1], modes[0]
					}
					for _, mode := range modes {
						if !t.Run(fmt.Sprintf("r%d_%s_%s_%s_%d", copies, engine, mode, kind, repetition), func(t *testing.T) {
							completeCostArm(t, ctx, f, native, client, sources[engine], proof, engine, mode, kind, files, repetition, copies)
						}) {
							t.Fatal("stopped at first failed complete arm")
						}
					}
				}
			}
		}
		// Release process-local connections; durable published evidence remains.
		f.Close()
	}
}

// One joint-access prerequisite, not a retry of the rejected 108-arm screen.
// Normal publication may reuse compatible retained units; preparation is billed.
func TestCompleteQueryAccessCandidate(t *testing.T) {
	if os.Getenv("QUERY_ACCESS_CANDIDATE_TEST") != "1" {
		t.Skip("explicit joint physical-access prerequisite")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	client, err := trino.NewQueuedClient(ctx, "http://trino:8080")
	if err == nil {
		client, err = client.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	native, err := trino.New("http://trino:8080")
	if err == nil {
		native, err = native.WithUser("constructdb_reader")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("complete_cost_physical_policy=%s", projectionPhysicalLayoutVersion)
	for _, rung := range []struct {
		namespace string
		copies    int64
	}{
		{"complete_query_1794511928164884987", 8192},
		{"complete_query_1794519188213503962", 131072},
	} {
		started := time.Now()
		verifyCompleteQuerySource(t, ctx, rung.namespace, rung.copies)
		f, err := openPreparedDecisionSource(ctx, rung.namespace, "", rung.namespace, true, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.Close)
		res, err := f.control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=requested+1,ready_at=clock_timestamp() WHERE namespace=$1 AND requested=completed`, rung.namespace)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 3 {
			t.Fatal("expected idle derivations", n, err)
		}
		if _, err := f.prepare(ctx); err != nil {
			t.Fatal(err)
		}
		prepareCompleteQueryIndexes(t, ctx, f)
		completeCostIndexes(t, ctx, f)
		sources, proof, files := completeCostSources(t, ctx, f, native)
		t.Logf("complete_cost_preparation copies=%d seconds=%.6f files=%d proof=%s", rung.copies, time.Since(started).Seconds(), files, proof)
		for _, engine := range []string{"duckdb", "trino"} {
			for _, arm := range []struct{ mode, kind string }{{"native", "groups"}, {"compiled", "groups"}, {"compiled", "field_selective"}} {
				if !t.Run(fmt.Sprintf("r%d_%s_%s_%s", rung.copies, engine, arm.mode, arm.kind), func(t *testing.T) {
					completeCostArm(t, ctx, f, native, client, sources[engine], proof, engine, arm.mode, arm.kind, files, 0, rung.copies)
				}) {
					t.Fatal("stopped at first failed prerequisite arm")
				}
			}
		}
		f.Close()
	}
}

// Read-only storage-service diagnostic on one retained source. No republication,
// new layout, old-arm reuse or architecture acceptance. Two ordinary 20s queries
// distinguish a native broad scan from the fully admitted selective path.
func TestCompleteQueryStorageService(t *testing.T) {
	if os.Getenv("QUERY_STORAGE_SERVICE_TEST") != "1" {
		t.Skip("explicit local storage-service diagnosis")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	const ns = "complete_query_1794519188213503962"
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	native, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	native, err = native.WithUser("constructdb_reader")
	if err != nil {
		t.Fatal(err)
	}
	sources, proof, files := completeCostSources(t, ctx, f, native)
	completeCostArm(t, ctx, f, native, nil, sources["duckdb"], proof, "duckdb", "native", "groups", files, 0, 131072)
	completeCostArm(t, ctx, f, native, nil, sources["duckdb"], proof, "duckdb", "compiled", "field_selective", files, 0, 131072)
}

// One correctness-only replay after the frozen candidate failed. Deliberately
// does NOT grade optimization/growth or resume the rejected comparison.
func TestCompleteQueryColdFallback(t *testing.T) {
	completeQueryColdCheck(t, os.Getenv("QUERY_COLD_FALLBACK_NAMESPACE"), false)
}

func TestCompleteQueryJoinConstraint(t *testing.T) {
	completeQueryColdCheck(t, os.Getenv("QUERY_JOIN_CONSTRAINT_NAMESPACE"), true)
}

type completeQueryAccessLimits struct {
	HTTPBytes, GETs int64
	Seconds         float64
}

func completeQueryColdCheck(t *testing.T, namespace string, qualify bool, accessLimits ...completeQueryAccessLimits) {
	t.Helper()
	if namespace == "" {
		t.Skip("explicit retained-source cancellation regression")
	}
	if !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(namespace) {
		t.Fatal("invalid retained namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, namespace, "", namespace, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cat, plan, err := completeQueryCatalogPlan("field_selective")
	if err != nil {
		t.Fatal(err)
	}
	meter := &querywork.Meter{}
	qctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	qctx = WithQueryDBObserver(qctx, meter.Connection)
	phases := map[string]int{}
	durations := map[string]float64{}
	qctx = WithQueryPhaseObserver(qctx, func(e QueryPhaseEvent) {
		if e.End {
			phases[e.Phase]++
			durations[e.Phase] += e.Elapsed.Seconds()
		}
	})
	started := time.Now()
	cut, err := f.reader.Capture(qctx, cat.Tenant, []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, executeErr := f.reader.Execute(qctx, cut, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
	release, releaseStop := context.WithTimeout(context.Background(), 5*time.Second)
	err = errors.Join(executeErr, f.reader.ReleaseCut(release, cut))
	releaseStop()
	elapsed := time.Since(started).Seconds()
	diagnostic, finish := context.WithTimeout(context.Background(), 5*time.Second)
	work, workErr := meter.Take(diagnostic, "http://trino:8080")
	finish()
	checkErr := decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, 1, false)
	t.Logf("complete_cold_fallback %s", mustJSON(map[string]any{"namespace": namespace, "seconds": elapsed, "complete": out.Complete, "exact": err == nil && checkErr == nil, "phases": phases, "phase_seconds": durations, "work": work, "accounting_complete": workErr == nil, "error": preparedDecisionError(err), "optimization_qualified": false}))
	if err != nil || checkErr != nil || workErr != nil || !out.Complete || elapsed >= 20 {
		t.Fatal(preparedDecisionError(errors.Join(err, checkErr, workErr)))
	}
	if qualify {
		join := work.DuckDB["posting_join"]
		if phases["posting_selection_admitted"] != 1 || phases["posting_join_selection_admitted"] != 2 || phases["posting_join_literal"] != 1 || join.BodyBytes <= 0 || join.BodyBytes > 6833470/4 {
			t.Fatal("join-constraint prerequisite failed", phases, join.BodyBytes)
		}
		t.Log("join_constraint_prerequisite PASS; growth comparison remains separate")
	}
	if len(accessLimits) > 0 {
		limit := accessLimits[0]
		var total, gets int64
		for _, part := range work.DuckDB {
			total += part.BodyBytes
			gets += part.GET
		}
		if total <= 0 || total > limit.HTTPBytes || limit.GETs > 0 && gets > limit.GETs || limit.Seconds > 0 && elapsed > limit.Seconds {
			t.Fatal("complete access budget", total, gets, elapsed, limit)
		}
		t.Logf("physical_access_prerequisite PASS total_http_bytes=%d gets=%d limit=%+v", total, gets, limit)
	}
}

// Publish new physical artifacts from the SAME raw snapshots. Keep a real old
// cut pinned and verify it after replacement. This is a one-query prerequisite,
// not a retry/reclassification of the rejected 108-arm comparison.
func TestCompleteQueryPhysicalAccess(t *testing.T) {
	testCompleteQueryPhysicalAccess(t, os.Getenv("QUERY_PHYSICAL_ACCESS_NAMESPACE"), 3*time.Minute, false, true)
}

func TestCompleteQueryHashAccess(t *testing.T) {
	testCompleteQueryPhysicalAccess(t, os.Getenv("QUERY_HASH_ACCESS_NAMESPACE"), 7*time.Minute, true, true)
}

func TestCompleteQueryHashRetention(t *testing.T) {
	testCompleteQueryPhysicalAccess(t, os.Getenv("QUERY_HASH_RETENTION_NAMESPACE"), 150*time.Second, true, false)
}

func TestCompleteQueryLayoutAccess(t *testing.T) {
	testCompleteQueryPhysicalAccess(t, os.Getenv("QUERY_LAYOUT_ACCESS_NAMESPACE"), 7*time.Minute, true, true)
}

func testCompleteQueryPhysicalAccess(t *testing.T, ns string, preparationBudget time.Duration, requireHash, performance bool) {
	t.Helper()
	if ns == "" {
		t.Skip("explicit retained-source physical replacement prerequisite")
	}
	if !regexp.MustCompile(`^complete_query_[0-9]+$`).MatchString(ns) {
		t.Fatal("invalid namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), preparationBudget)
	defer cancel()
	verifyCompleteQuerySource(t, ctx, ns, 131072)
	f, err := openPreparedDecisionSource(ctx, ns, "", ns, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cat, plan, err := completeQueryCatalogPlan("field_selective")
	if err != nil {
		t.Fatal(err)
	}
	old, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.reader.ReleaseCut(context.Background(), old); err != nil {
			t.Error(err)
		}
	}()
	// Ordinary captures expire after one minute. Use the actual signed cursor
	// lifecycle for a historical read spanning background preparation, rather
	// than changing expiry SQL or pretending an expired capture stays usable.
	if _, err = f.control.ExecContext(ctx, recordCursorDDL); err != nil {
		t.Fatal(err)
	}
	api := &CollectionAPI{admission: f.admission, reader: f.reader}
	scope := jsonprofile.Collection{TenantID: "tenant", CollectionID: "assets"}
	retained, err := api.saveRecordCursor(ctx, scope, collectionapi.Query{Plan: plan}, cat, collectionapi.Result{}, old)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := api.closeRecordCursor(context.Background(), retained); err != nil {
			t.Error(err)
		}
	}()
	for name, s := range old.tables {
		t.Logf("physical_access_retained collection=%s artifact=%s", name, mustJSON(s.projectionArtifact))
	}
	started := time.Now()
	// Schedule normal derivation, not a synthetic artifact/coverage publication.
	if requireHash || os.Getenv("QUERY_PHYSICAL_ACCESS_RESUME") != "1" {
		res, err := f.control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=requested+1,ready_at=clock_timestamp() WHERE namespace=$1 AND requested=completed`, ns)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := res.RowsAffected(); err != nil || n != 3 {
			t.Fatal("expected exactly three idle collection derivations", n, err)
		}
	} else {
		t.Log("physical_access_resume existing requested work only; prior preparation failure and costs retained")
	}
	if _, err := f.prepare(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("physical_access_republication seconds=%.6f", time.Since(started).Seconds())
	if requireHash {
		current, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer f.reader.ReleaseCut(context.Background(), current)
		current, err = f.reader.withPublishedFieldContracts(ctx, current)
		if err != nil {
			t.Fatal(err)
		}
		for name, s := range current.tables {
			if !s.rangeDirectory || s.rangeDirectoryBits != 4 {
				t.Fatal("hash directory not published", name, s.rangeDirectory, s.rangeDirectoryBits)
			}
			t.Logf("hash_access_publication collection=%s bits=%d artifact=%s", name, s.rangeDirectoryBits, mustJSON(s.projectionArtifact))
			if !performance {
				previous := old.tables[name].projectionArtifact
				if previous.Location == s.projectionArtifact.Location {
					t.Fatal("no replacement", name)
				}
				var differences int
				if err := f.control.QueryRowContext(ctx, `WITH old AS (SELECT location,row_count FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2), current AS (SELECT location,row_count FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$3)
SELECT count(*) FROM ((SELECT * FROM old EXCEPT ALL SELECT * FROM current) UNION ALL (SELECT * FROM current EXCEPT ALL SELECT * FROM old)) differences`, ns, previous.Location, s.projectionArtifact.Location).Scan(&differences); err != nil || differences != 0 {
					t.Fatal("unchanged units rewritten", name, differences, err)
				}
				t.Logf("hash_retention_reuse collection=%s files=%d exact_same_units=true", name, s.projectionArtifact.FileCount)
			}
		}
	}
	// New-query cost first: a truly fresh reader, no warmed query replay.
	limits := completeQueryAccessLimits{HTTPBytes: 82986503 / 4}
	if requireHash {
		limits.GETs, limits.Seconds = 509, 5.942357376
	}
	if os.Getenv("QUERY_LAYOUT_ACCESS_NAMESPACE") != "" {
		limits = completeQueryAccessLimits{HTTPBytes: 17286924 / 2, GETs: 300, Seconds: 2*2.135326030 + 0.5}
	}
	if performance {
		completeQueryColdCheck(t, ns, true, limits)
	} else {
		t.Log("physical_access_performance NOT RUN; retained-cut correctness only")
	}
	reloaded, _, err := api.loadRecordCursor(ctx, scope, retained.token("retained"))
	if err != nil {
		t.Fatal(err)
	}
	old = reloaded.cut(f.reader)
	out, err := f.reader.Execute(ctx, old, cat, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
	check := decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, 1, false)
	if err != nil || check != nil || !out.Complete {
		t.Fatal("retained old artifact answer", err, check)
	}
	t.Log("physical_access_old_cut PASS exact answer after physical replacement")
}
