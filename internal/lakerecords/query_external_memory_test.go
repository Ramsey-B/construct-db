package lakerecords

// Qualification only. Publication and querying run in separate processes; the
// reader must have a real cgroup limit, not just a DuckDB buffer setting.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/testutil/querywork"
)

const externalMemoryNamespace = "external_memory_v1_20261113"
const externalMemoryCopies int64 = 524288
const externalMemoryProcessBytes int64 = 512 << 20

// Compare the native scan and the exact publication population receipt on the
// protected source of the large-mutation fork.
func TestRetainedLargeRawAggregateAndPopulation(t *testing.T) {
	if os.Getenv("LARGE_RAW_SCAN_VERIFY") != "1" {
		t.Skip("explicit retained bucket fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, externalMemoryNamespace, "", externalMemoryNamespace, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.reader.rawBaseline = true
	f.reader.open = func(ctx context.Context) (*sql.DB, error) {
		db, err := completeQueryReaderOpen(ctx)
		if err == nil {
			_, err = db.ExecContext(ctx, "SET threads=2; SET memory_limit='256MB'; SET max_temp_directory_size='512MB'")
		}
		if err != nil && db != nil {
			db.Close()
		}
		return db, err
	}
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	raw := cut.tables["assets"]
	if raw.TableUUID != "01a1d667-7a09-7432-9f11-c45f41d5063d" || raw.SnapshotID != 4497434577058700890 || !raw.rawIdentityVerified {
		t.Fatal("expected the frozen large-mutation source")
	}
	const records = 3145728
	const sum = "4722366482869968699392"
	t.Run("aggregate", func(t *testing.T) {
		bound := f.catalog.Collections["assets"]
		bound.ValidateTypes = false // The catalog used by the gate is for this exact cut.
		f.catalog.Collections["assets"] = bound
		plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "assets", Output: "assets", Mode: "sum", SumField: "cost"}
		seenSourceCheck := false
		observed := WithQueryPhaseObserver(ctx, func(phase QueryPhaseEvent) {
			if phase.Phase == "source_check" {
				seenSourceCheck = true
			}
			if phase.End {
				t.Logf("aggregate phase=%s seconds=%.3f", phase.Phase, phase.Elapsed.Seconds())
			}
		})
		start := time.Now()
		result, err := f.reader.Execute(observed, cut, f.catalog, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
		elapsed := time.Since(start)
		if err != nil || !result.Complete || result.Count != records || result.Sum == nil || *result.Sum != sum ||
			seenSourceCheck || elapsed >= 20*time.Second {
			t.Fatalf("aggregate did not pass: seconds=%.3f count=%d separate_source_check=%t err=%v", elapsed.Seconds(), result.Count, seenSourceCheck, preparedDecisionError(err))
		}
		t.Logf("aggregate seconds=%.3f count=%d sum=%s", elapsed.Seconds(), result.Count, *result.Sum)
	})
	t.Run("population", func(t *testing.T) {
		s := schemaSnapshot{reader: f.reader, cut: cut, collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "assets"}}
		start := time.Now()
		legacy, err := s.ExactPopulation(ctx)
		if err != nil || legacy != records {
			t.Fatal("native Iceberg population", legacy, preparedDecisionError(err))
		}
		t.Logf("first_population seconds=%.3f count=%d", time.Since(start).Seconds(), legacy)
		usedReceipt := false
		observed := WithQueryPhaseObserver(ctx, func(phase QueryPhaseEvent) {
			usedReceipt = usedReceipt || phase.Phase == "schema_population_receipt"
		})
		start = time.Now()
		exact, err := s.ExactPopulation(observed)
		if err != nil || exact != legacy || !usedReceipt {
			t.Fatal("receipt population", exact, usedReceipt, preparedDecisionError(err))
		}
		t.Logf("receipt_population seconds=%.3f count=%d", time.Since(start).Seconds(), exact)
	})
}

func externalMemoryCgroup(name string) (int64, error) {
	b, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", name))
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
}

// Explain the exact protected execution statement without executing the answer
// query. Manifest binding and field-contract admission still use the real path.
func TestExternalMemoryExplain(t *testing.T) {
	if os.Getenv("QUERY_EXTERNAL_MEMORY_EXPLAIN") != "1" {
		t.Skip("explicit nonexecuting retained-fixture plan diagnostic")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, externalMemoryNamespace, "", externalMemoryNamespace, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	proof, err := f.sourceProof(cut)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"sum", "groups"} {
		catalog, plan, err := completeQueryCatalogPlan(kind)
		if err != nil {
			t.Fatal(err)
		}
		err = f.reader.runCompiledQuery(ctx, cut, catalog, plan, QueryLimits{Rows: 100, Bytes: 1 << 20}, func(ctx context.Context, db *sql.DB, q querySQL) error {
			if _, err := db.ExecContext(ctx, "SET threads=1; SET memory_limit='128MiB'; SET max_temp_directory_size='1GiB'"); err != nil {
				return err
			}
			statement, err := bindQueryStatement(q.text, q.args)
			if err != nil {
				return err
			}
			var key, physical string
			if err := db.QueryRowContext(ctx, "EXPLAIN (FORMAT JSON) "+statement.text, statement.args...).Scan(&key, &physical); err != nil {
				return err
			}
			t.Logf("external_memory_explain %s", mustJSON(map[string]any{"kind": kind, "proof": proof, "sql": statement.text, "physical": json.RawMessage(physical), "strategy": q.strategy, "source_checks": len(q.checks), "answer_query_executed": false}))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestExternalMemoryPrepare(t *testing.T) {
	if os.Getenv("QUERY_EXTERNAL_MEMORY_PREPARE") != "1" {
		t.Skip("explicit frozen out-of-core fixture publication")
	}
	runExternalMemoryPreparation(t, false)
}

func TestExternalMemoryResume(t *testing.T) {
	if os.Getenv("QUERY_EXTERNAL_MEMORY_RESUME") != "1" {
		t.Skip("explicit bounded checkpoint continuation; never republishes raw data")
	}
	runExternalMemoryPreparation(t, true)
}

func runExternalMemoryPreparation(t *testing.T, resume bool) {
	t.Helper()
	budget := 15 * time.Minute
	if resume {
		budget = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	var minimum atomic.Uint64
	minimum.Store(^uint64(0))
	done := make(chan struct{})
	stopped := make(chan struct{})
	defer func() {
		close(done)
		<-stopped
		t.Logf("external_memory_preparation_min_free_bytes=%d", minimum.Load())
	}()
	go func() {
		defer close(stopped)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			var stat syscall.Statfs_t
			if err := syscall.Statfs("/tmp", &stat); err != nil {
				t.Error("disk accounting", err)
				cancel()
				return
			}
			free := stat.Bavail * uint64(stat.Bsize)
			if free < minimum.Load() {
				minimum.Store(free)
			}
			if free < 512<<20 {
				t.Error("preparation disk reserve exhausted")
				cancel()
				return
			}
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	if !resume {
		preparePublishedQuerySource(t, ctx, externalMemoryNamespace, externalMemoryCopies, false)
	}
	f, err := openPreparedDecisionSource(ctx, externalMemoryNamespace, "", externalMemoryNamespace, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.prepare(ctx); err != nil {
		t.Fatal("protected typed publication", err)
	}
	cut, err := f.reader.Capture(ctx, "tenant", []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	proof, err := f.sourceProof(cut)
	if err != nil {
		t.Fatal(err)
	}
	db, err := completeQueryReaderOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var totalCompressed, totalDecoded int64
	for _, name := range []string{"assets", "people", "teams"} {
		s := cut.tables[name]
		// Two commutative sums of the halves of a 128-bit digest plus count compare persisted
		// raw bytes/identities with the deterministic generator, without retaining
		// the corpus in Go or a full EXCEPT/sort working set.
		fingerprint := `SELECT count(*),sum(md5_number_lower(record_id||content_hash)::HUGEINT)::VARCHAR,sum(md5_number_upper(record_id||content_hash)::HUGEINT)::VARCHAR FROM `
		var gotN, wantN int64
		var gotA, gotB, wantA, wantB string
		if err := db.QueryRowContext(ctx, fingerprint+"iceberg_scan(?,snapshot_from_id:=?)", s.MetadataLocation, s.SnapshotID).Scan(&gotN, &gotA, &gotB); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, fingerprint+byteVolumeRawSource(name, 0, externalMemoryCopies)).Scan(&wantN, &wantA, &wantB); err != nil || gotN != wantN || gotA != wantA || gotB != wantB {
			t.Fatal("persisted source fingerprint mismatch", name, err)
		}
		rows, err := db.QueryContext(ctx, "SELECT location FROM read_parquet(?) ORDER BY ordinal", s.projectionArtifact.Location)
		if err != nil {
			t.Fatal(err)
		}
		var paths []string
		for rows.Next() {
			var path string
			if err := rows.Scan(&path); err != nil {
				t.Fatal(err)
			}
			paths = append(paths, path)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		var compressed, decoded int64
		// Exclude unused hashes, raw payload, profiles and source identity text.
		// Only record IDs, live flags and actual projected values/states count.
		selected := `path_in_schema IN ('record_id','deleted') OR regexp_matches(path_in_schema,'^p_000[123](_s)?$')`
		if name == "assets" {
			selected = `path_in_schema IN ('record_id','deleted') OR regexp_matches(path_in_schema,'(^|, )f(0|1|2|5|8)_[vs]$')`
		} else if name == "teams" {
			selected = `path_in_schema IN ('record_id','deleted') OR regexp_matches(path_in_schema,'^p_000[12](_s)?$')`
		}
		if err = db.QueryRowContext(ctx, `SELECT sum(total_compressed_size),sum(total_uncompressed_size) FROM parquet_metadata(?) WHERE `+selected, paths).Scan(&compressed, &decoded); err != nil {
			t.Fatal(err)
		}
		totalCompressed += compressed
		totalDecoded += decoded
		t.Logf("external_memory_source %s", mustJSON(map[string]any{"collection": name, "rows": gotN, "files": len(paths), "fingerprints_match": true, "projected_compressed_bytes": compressed, "projected_decoded_bytes": decoded}))
	}
	t.Logf("external_memory_prepared %s", mustJSON(map[string]any{"namespace": externalMemoryNamespace, "records": 11 * externalMemoryCopies, "proof": proof, "projected_compressed_bytes": totalCompressed, "projected_decoded_bytes": totalDecoded, "reader_process_limit": externalMemoryProcessBytes, "bulk_not_http_ingestion": true}))
	if totalDecoded <= externalMemoryProcessBytes {
		t.Fatal("fixture does not exceed reader process memory; do not claim out-of-core")
	}
}

func TestExternalMemoryQuery(t *testing.T) {
	if os.Getenv("QUERY_EXTERNAL_MEMORY_TEST") != "1" {
		t.Skip("explicit cgroup-bounded external-memory query")
	}
	limit, err := externalMemoryCgroup("memory.max")
	if err != nil || limit != externalMemoryProcessBytes {
		t.Fatal("wrong process envelope", limit, err)
	}
	swap, err := externalMemoryCgroup("memory.swap.max")
	if err != nil || swap != 0 {
		t.Fatal("swap must be disabled", swap, err)
	}
	defer func() {
		report := map[string]string{}
		for _, name := range []string{"memory.max", "memory.high", "memory.peak", "memory.events", "memory.stat", "memory.swap.current", "cpu.max", "cpu.stat"} {
			wire, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", name))
			if err != nil {
				t.Error(err)
			}
			report[name] = strings.TrimSpace(string(wire))
		}
		t.Logf("external_memory_cgroup %s", mustJSON(report))
		if report["memory.swap.current"] != "0" {
			t.Error("reader used swap")
		}
		for _, line := range strings.Split(report["memory.events"], "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && (fields[0] == "oom" || fields[0] == "oom_kill") && fields[1] != "0" {
				t.Error("reader had OOM event", line)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, externalMemoryNamespace, "", externalMemoryNamespace, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.reader.Close()
	dir := t.TempDir()
	opener := func(ctx context.Context) (*sql.DB, error) {
		db, err := completeQueryReaderOpen(ctx)
		if err == nil {
			_, err = db.ExecContext(ctx, "SET threads=1; SET memory_limit='128MiB'; SET max_temp_directory_size='1GiB'; SET temp_directory="+bulkSQLLiteral(dir))
		}
		if err != nil && db != nil {
			db.Close()
		}
		return db, err
	}
	f.reader, err = NewQueryReader(f.admission, f.load, QueryReaderOptions{ProtectCuts: true, UsePublishedFieldContracts: true, Open: opener})
	if err != nil {
		t.Fatal(err)
	}
	spilled := false
	for _, kind := range []string{"sum", "groups"} {
		if !t.Run(kind, func(t *testing.T) {
			// Ordinary 20-second deadline is unchanged. Diagnostic context merely
			// emits the physical profile; its longer internal cap cannot extend it.
			qctx, stop := context.WithTimeout(ctx, 20*time.Second)
			defer stop()
			profile := filepath.Join(dir, kind+".json")
			qctx, err = WithQueryDiagnostic(qctx, QueryDiagnosticOptions{Timeout: 21 * time.Second, ProfilePath: profile})
			if err != nil {
				t.Fatal(err)
			}
			meter := &querywork.Meter{}
			qctx = WithQueryDBObserver(qctx, func(db *sql.DB, purpose string) func() {
				// Read settings on the actual checked-out execution connection,
				// rather than treating an opener's SET as measured evidence.
				var memory, spill string
				var threads int
				var reuse bool
				if e := db.QueryRowContext(qctx, `SELECT current_setting('memory_limit'),current_setting('max_temp_directory_size'),current_setting('threads'),current_setting('httpfs_connection_caching')`).Scan(&memory, &spill, &threads, &reuse); e != nil {
					t.Error("execution settings unavailable", e)
					stop()
					return func() {}
				} else {
					t.Logf("external_memory_settings %s", mustJSON(map[string]any{"purpose": purpose, "buffer": memory, "spill": spill, "threads": threads, "http_connection_reuse": reuse}))
					if memory != "128.0 MiB" || spill != "1.0 GiB" || threads != 1 || !reuse {
						t.Error("execution settings differ from frozen envelope")
						stop()
						return func() {}
					}
				}
				return meter.Connection(db, purpose)
			})
			started := time.Now()
			cut, err := f.reader.Capture(qctx, "tenant", []string{"assets", "people", "teams"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer f.reader.ReleaseCut(context.Background(), cut)
			proof, err := f.sourceProof(cut)
			if err != nil {
				t.Fatal(err)
			}
			catalog, plan, err := completeQueryCatalogPlan(kind)
			if err != nil {
				t.Fatal(err)
			}
			out, runErr := f.reader.Execute(qctx, cut, catalog, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
			elapsed := time.Since(started).Seconds()
			checkErr := decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, externalMemoryCopies, kind == "groups")
			var stats map[string]any
			wire, profileErr := os.ReadFile(profile)
			if profileErr == nil {
				profileErr = json.Unmarshal(wire, &stats)
			}
			peak, peakErr := externalMemoryCgroup("memory.peak")
			work, workErr := meter.Take(context.Background(), "")
			spill, _ := stats["system_peak_temp_dir_size"].(float64)
			spilled = spilled || spill > 0
			t.Logf("external_memory_query %s", mustJSON(map[string]any{"kind": kind, "proof": proof, "records": 11 * externalMemoryCopies, "seconds": elapsed, "exact": runErr == nil && checkErr == nil, "complete": out.Complete, "strategy": out.Strategy, "error": preparedDecisionError(runErr), "profile_error": fmt.Sprint(profileErr), "profile": stats, "memory_peak_bytes": peak, "memory_limit_bytes": limit, "spill_bytes": spill, "work": work, "accounting_complete": workErr == nil && peakErr == nil}))
			if runErr != nil || checkErr != nil || !out.Complete || profileErr != nil || peakErr != nil || peak > limit || workErr != nil || elapsed >= 20 || strings.Contains(out.Strategy, "raw") || !strings.HasSuffix(out.Strategy, "_artifact") {
				t.Fatal("external-memory query failed", runErr, checkErr, profileErr, peakErr, workErr)
			}
		}) {
			return
		}
	}
	if !spilled {
		t.Fatal("no actual spill: external-memory execution unproven")
	}
}
