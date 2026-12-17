package lakerecords

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

// A file-count experiment, not a volume generator or an alternate executor.
// Production preparation creates the initial artifacts. Resharding copies their
// exact typed values/proofs, changing only physical file boundaries. Both actual
// compilers execute all their guards; a raw/mixed fallback is a hard failure.
func TestPreparedFileCount(t *testing.T) {
	if os.Getenv("QUERY_FILE_COUNT_TEST") != "1" {
		t.Skip("explicit fixed-resource local file-count screen")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	schema := fmt.Sprintf("file_count_%d", time.Now().UnixNano())
	f, err := openPreparedDecisionFixture(ctx, "base", schema, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	started := time.Now()
	if _, err = f.prepare(ctx); err != nil {
		t.Fatal(preparedDecisionError(err))
	}
	t.Logf("file_count_initial_prepare seconds=%.6f namespace=%s", time.Since(started).Seconds(), schema)
	cut, err := f.reader.Capture(ctx, f.catalog.Tenant, []string{"assets", "people", "teams"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.reader.ReleaseCut(context.Background(), cut)
	client, err := trino.New("http://trino:8080")
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) trino.Result {
		t.Helper()
		r, e := client.Query(ctx, sql)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	query("CREATE SCHEMA lake." + schema)
	register := projectionInteropRegistrarInWarehouse(t, ctx, schema, "trino_application")
	db, err := preparedDecisionOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Fixture construction is separate from timed execution. Sorted partitions
	// and one writer avoid reopening a partition into multiple physical files;
	// keep only eight writer buffers open even at the largest file-count rung.
	if _, err = db.ExecContext(ctx, "SET threads=1; SET partitioned_write_max_open_files=8"); err != nil {
		t.Fatal(err)
	}
	owner := querySQL{}
	defer owner.cleanupStages(db)
	sources := map[string]string{}
	for _, name := range []string{"assets", "people", "teams"} {
		s := cut.tables[name]
		variable, e := prepareArtifactFiles(ctx, db, *s.projectionArtifact, &owner)
		if e != nil {
			t.Fatal(e)
		}
		sources[name] = "read_parquet(getvariable('" + variable + "'))"
	}
	_, _, cases := querytest.PlanFixture()
	for rung, files := range []int{16, 64, 256} {
		started := time.Now()
		physical := QueryCut{tenant: cut.tenant, tables: map[string]TableSnapshot{}}
		in := trino.QueryInput{Catalog: f.catalog, Sources: map[string]trino.QuerySource{}}
		var rowsTotal, bytesTotal int64
		var proof strings.Builder
		for _, name := range []string{"assets", "people", "teams"} {
			s := cut.tables[name]
			a := *s.projectionArtifact
			a.FileCount = int64(files)
			prefix := fmt.Sprintf("s3://trino-application/%s/f%d/%s", schema, files, name)
			a.Location = prefix + "/manifest.parquet"
			a.FilesHash = queryspec.ArtifactFilesSeed(a)
			// One streaming copy, not one full-population scan for each output.
			if _, err = db.ExecContext(ctx, fmt.Sprintf("COPY (SELECT *,hash(record_id)%%%d shard FROM %s ORDER BY shard,record_id) TO %s (FORMAT PARQUET,COMPRESSION ZSTD,PARTITION_BY(shard))", files, sources[name], bulkSQLLiteral(prefix+"/data"))); err != nil {
				t.Fatal(err)
			}
			var paths []string
			listed, e := db.QueryContext(ctx, "SELECT file FROM glob(?) ORDER BY file", prefix+"/data/*/*.parquet")
			if e != nil {
				t.Fatal(e)
			}
			for listed.Next() {
				var path string
				if e = listed.Scan(&path); e != nil {
					t.Fatal(e)
				}
				paths = append(paths, path)
			}
			if e = listed.Err(); e != nil {
				t.Fatal(e)
			}
			listed.Close()
			if len(paths) != files {
				t.Fatalf("expected exactly %d files, got %d", files, len(paths))
			}
			if _, err = db.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE fc_manifest(ordinal BIGINT,unit_id VARCHAR,unit_version VARCHAR,location VARCHAR,row_count BIGINT,prefix VARCHAR)"); err != nil {
				t.Fatal(err)
			}
			counts := make([]int64, files)
			var rows, bytes int64
			for i, path := range paths {
				var size int64
				if e = db.QueryRowContext(ctx, "SELECT num_rows,file_size_bytes FROM parquet_file_metadata(?)", path).Scan(&counts[i], &size); e != nil {
					t.Fatal(e)
				}
				rows += counts[i]
				bytes += size
				file := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprintf("unit-%d", i)), UnitVersion: hashString(path), Location: path, RowCount: counts[i]}
				a.FilesHash = queryspec.ArtifactFilesPrefix(a.FilesHash, file)
				if _, e = db.ExecContext(ctx, "INSERT INTO fc_manifest VALUES(?,?,?,?,?,?)", i+1, file.UnitID, file.UnitVersion, path, file.RowCount, a.FilesHash); e != nil {
					t.Fatal(e)
				}
			}
			if rows != a.RowCount {
				t.Fatal("resharding changed population", name, rows, a.RowCount)
			}
			if _, err = db.ExecContext(ctx, "COPY fc_manifest TO "+bulkSQLLiteral(a.Location)+" (FORMAT PARQUET,COMPRESSION ZSTD)"); err != nil {
				t.Fatal(err)
			}
			rowsTotal += rows
			bytesTotal += bytes
			s.projectionArtifact = &a
			physical.tables[name] = s
			table := fmt.Sprintf("f%d_%s", files, name)
			ddl, e := trino.ProjectionArtifactColumns(a.Version, s.projections)
			if e != nil {
				t.Fatal(e)
			}
			query("CREATE TABLE lake." + schema + "." + table + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
			for start := 0; start < len(paths); start += 128 {
				end := min(start+128, len(paths))
				register(table, paths[start:end], counts[start:end])
			}
			history := query("SELECT snapshot_id FROM lake." + schema + ".\"" + table + "$history\" ORDER BY made_current_at DESC LIMIT 1")
			id, e := strconv.ParseInt(string(history.Rows[0][0]), 10, 64)
			if e != nil {
				t.Fatal(e)
			}
			in.Sources[name] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: decisionRetainedSchema, Table: "base_" + name}, SnapshotID: s.SnapshotID, TableUUID: s.TableUUID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: table}, SnapshotID: id, Artifact: a, Layout: s.projections}}
			proof.WriteString(name + ":" + a.FilesHash + "\n")
		}
		if rowsTotal != 360448 {
			t.Fatal("wrong fixed population", rowsTotal)
		}
		t.Logf("file_count_build %s", mustJSON(map[string]any{"files": files * 3, "rows": rowsTotal, "bytes": bytesTotal, "seconds": time.Since(started).Seconds(), "proof": hashString(proof.String())}))
		physical = fileCountPreparedCut(physical)
		for repetition := 0; repetition < 3; repetition++ {
			engines := []string{"duckdb", "trino"}
			if (rung+repetition)%2 != 0 {
				engines = []string{"trino", "duckdb"}
			}
			for _, kind := range []string{"sum", "groups"} {
				plan := cases[1].Plan
				if kind == "groups" {
					plan = cases[3].Plan
				}
				for _, engine := range engines {
					if !t.Run(fmt.Sprintf("f%d_%s_%s_%d", files*3, engine, kind, repetition), func(t *testing.T) {
						runPreparedCostQuery(t, ctx, "file_count", engine, kind, files*3, repetition, 32768, hashString(proof.String()), physical, in, plan, client)
					}) {
						t.Fatal("frozen screen stopped at first failed arm")
					}
				}
			}
		}
	}
	if err = f.reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if err = f.cleanup(ctx); err != nil {
		t.Fatal("initial preparation cleanup", err)
	}
	t.Log("file_count_pass initial preparation cleaned; isolated reshaped fixture retained", schema)
}

func fileCountPreparedCut(cut QueryCut) QueryCut {
	// The compiler routes readiness by logical tree node, not collection name.
	// This only selects the path; full source/value guards still execute below.
	cut.projectedReady = map[string]bool{}
	for i := 0; i < len(cut.tables); i++ {
		cut.projectedReady[fmt.Sprintf("n%d", i)] = true
	}
	return cut
}

func TestPreparedFileCountCompiler(t *testing.T) {
	catalog, _, cases := querytest.PlanFixture()
	cut := QueryCut{tenant: catalog.Tenant, tables: map[string]TableSnapshot{}}
	in := trino.QueryInput{Catalog: catalog, Sources: map[string]trino.QuerySource{}}
	for name, layout := range preparedDecisionLayouts(catalog) {
		s := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/" + name + "/metadata/one.metadata.json", projections: layout, artifactFilesVariable: "files_" + name}
		a, err := projectionArtifactPlan(s)
		if err != nil {
			t.Fatal(err)
		}
		a.FileCount, a.RowCount, a.FilesHash = 16, 100, hashString("fixture manifest")
		s.projectionArtifact = &a
		cut.tables[name] = s
		in.Sources[name] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: "fixture", Table: name}, SnapshotID: 1, TableUUID: s.TableUUID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: "fixture", Table: "prepared_" + name}, SnapshotID: 2, Artifact: a, Layout: layout}}
	}
	cut = fileCountPreparedCut(cut)
	for _, index := range []int{1, 3} {
		q, err := compileLakeQuery(cut, catalog, cases[index].Plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
		if err != nil || !q.artifactProjected || strings.Contains(q.text, "iceberg_scan") {
			t.Fatal("file-count fixture selected raw", q.strategy, err)
		}
		for _, check := range q.checks {
			if strings.Contains(check.text, "iceberg_scan") {
				t.Fatal("raw guard selected")
			}
		}
		p, err := trino.CompileQuery(in, cases[index].Plan, queryspec.Limits{Rows: 100, Bytes: 1 << 20})
		if err != nil || len(p.PreparedCollections) != 3 {
			t.Fatal("Trino did not select all prepared sources", err)
		}
	}
}

func runPreparedCostQuery(t *testing.T, parent context.Context, metric, engine, kind string, files, repetition int, copies int64, proof string, cut QueryCut, in trino.QueryInput, plan queryspec.Plan, client *trino.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	limits := QueryLimits{Rows: 100, Bytes: 1 << 20}
	started := time.Now()
	var out queryspec.Output
	diagnostics := map[string]any{}
	var elapsed float64
	if engine == "duckdb" {
		db, err := preparedDecisionOpen(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		owner := querySQL{}
		defer owner.cleanupStages(db)
		local := cut
		local.tables = map[string]TableSnapshot{}
		manifestStart := time.Now()
		for _, name := range []string{"assets", "people", "teams"} {
			s := cut.tables[name]
			variable, e := prepareArtifactFiles(ctx, db, *s.projectionArtifact, &owner)
			if e != nil {
				t.Fatal(e)
			}
			s.artifactFilesVariable = variable
			local.tables[name] = s
		}
		diagnostics["manifest_seconds"] = time.Since(manifestStart).Seconds()
		q, err := compileLakeQuery(local, in.Catalog, plan, limits)
		if err != nil {
			t.Fatal(err)
		}
		if !q.artifactProjected || strings.Contains(q.text, "iceberg_scan") {
			t.Fatal("raw/mixed fallback")
		}
		if metric == "published_cost" && (len(q.checks) != 0 || strings.Contains(q.text, "count(DISTINCT record_id)")) {
			t.Fatal("publication-qualified query retained a source audit")
		}
		for _, check := range q.checks {
			if strings.Contains(check.text, "iceberg_scan") {
				t.Fatal("raw guard fallback")
			}
		}
		profile := filepath.Join(t.TempDir(), "matching.json")
		diagnostic, err := WithQueryDiagnostic(ctx, QueryDiagnosticOptions{Timeout: time.Minute, ProfilePath: profile})
		if err != nil {
			t.Fatal(err)
		}
		phases := map[string]float64{}
		diagnostic = WithQueryPhaseObserver(diagnostic, func(e QueryPhaseEvent) {
			if e.End {
				phases[e.Phase] += e.Elapsed.Seconds()
			}
		})
		r, err := executeLakeQuery(diagnostic, db, q, local, plan, limits)
		elapsed = time.Since(started).Seconds()
		if err != nil || !r.Complete {
			t.Fatal(r, err)
		}
		out = queryspec.Output{Count: r.Count, Sum: r.Sum, Groups: r.Groups, Records: r.Records}
		wire, err := os.ReadFile(profile)
		if err != nil {
			t.Fatal("missing matching profile", err)
		}
		var stats map[string]any
		if json.Unmarshal(wire, &stats) != nil {
			t.Fatal("invalid matching profile")
		}
		selected := map[string]any{}
		for _, key := range []string{"planner", "planner_binding", "all_optimizers", "physical_planner", "cpu_time", "system_peak_buffer_memory", "system_peak_temp_dir_size", "total_bytes_read", "total_bytes_written"} {
			v, ok := stats[key]
			if !ok {
				t.Fatal("missing matching metric", key)
			}
			selected[key] = v
		}
		diagnostics["matching_profile"] = selected
		diagnostics["matching_operators"] = preparedCostOperators(stats)
		diagnostics["phases_seconds"] = phases
	} else {
		p, err := trino.CompileQuery(in, plan, queryspec.Limits(limits))
		if err != nil {
			t.Fatal(err)
		}
		if len(p.PreparedCollections) != 3 {
			t.Fatal("raw/mixed fallback")
		}
		if metric == "published_cost" && len(p.Integrity)+len(p.Coverage)+len(p.Contracts)+len(p.Transforms) != 0 {
			t.Fatal("publication-qualified Trino retained a source audit")
		}
		type statement struct {
			phase, id string
			seconds   float64
		}
		var statements []statement
		query := func(phase, sql string) trino.Result {
			t.Helper()
			at := time.Now()
			r, e := client.Query(ctx, sql)
			if e != nil {
				t.Fatal(phase, e)
			}
			statements = append(statements, statement{phase, r.ID, time.Since(at).Seconds()})
			return r
		}
		for phase, group := range [][]string{p.Integrity, p.Coverage, p.Contracts, p.Transforms} {
			for _, sql := range group {
				r := query(fmt.Sprintf("guard_%d", phase), sql)
				if len(r.Rows) != 1 || len(r.Rows[0]) != 1 || string(r.Rows[0][0]) != "0" {
					t.Fatal("source guard", r)
				}
			}
		}
		summary := query("summary", p.Summary)
		payloadSQL, err := p.PayloadSQL(summary)
		if err != nil {
			t.Fatal(err)
		}
		var payload *trino.Result
		if payloadSQL != "" {
			r := query("payload", payloadSQL)
			payload = &r
		}
		out, err = p.DecodeOutput(summary, payload)
		if err != nil {
			t.Fatal(err)
		}
		elapsed = time.Since(started).Seconds()
		// Diagnostics are outside the measured guarded query, not zero-cost
		// fallback values if history has expired.
		var inputBytes int64
		for _, s := range statements {
			profile, e := client.Profile(parent, s.id)
			if e != nil {
				t.Fatal(e)
			}
			if metric == "published_cost" {
				value := profile.Stats.PhysicalInputDataSize
				n, e := strconv.ParseInt(strings.TrimSuffix(value, "B"), 10, 64)
				if e != nil || !strings.HasSuffix(value, "B") || n < 0 {
					t.Fatal("physical byte accounting unavailable", value, e)
				}
				inputBytes += n
			}
			t.Logf("%s_statement %s", metric, mustJSON(map[string]any{"files": files, "copies": copies, "kind": kind, "repetition": repetition, "phase": s.phase, "seconds": s.seconds, "query_id": s.id, "stats": profile.Stats, "stage_count": profile.StageCount}))
		}
		diagnostics["statements"] = len(statements)
		if metric == "published_cost" {
			diagnostics["physical_input_bytes"] = inputBytes
		}
	}
	expectedCopies := copies
	if kind == "field_selective" {
		expectedCopies = 1
	}
	if err := decisionCheck(out, expectedCopies, kind == "groups"); err != nil {
		t.Fatal(err)
	}
	if elapsed >= 20 {
		t.Fatal("normal guarded-query deadline exceeded", elapsed)
	}
	t.Logf("%s_query %s", metric, mustJSON(map[string]any{"engine": engine, "kind": kind, "files": files, "copies": copies, "repetition": repetition, "seconds": elapsed, "proof": proof, "count": out.Count, "sum": out.Sum, "exact": true, "diagnostics": diagnostics}))
}

// Self time, not cumulative CPU: summing parent cpu_time would count descendants
// repeatedly. Preserve the most expensive operators for bounded diagnostic logs.
func preparedCostOperators(profile map[string]any) []map[string]any {
	var operators []map[string]any
	var visit func(map[string]any)
	visit = func(node map[string]any) {
		if _, ok := node["operator_timing"].(float64); ok {
			operators = append(operators, map[string]any{"name": node["operator_name"], "seconds": node["operator_timing"], "rows": node["operator_cardinality"], "rows_scanned": node["operator_rows_scanned"], "extra": node["extra_info"]})
		}
		children, _ := node["children"].([]any)
		for _, child := range children {
			if obj, ok := child.(map[string]any); ok {
				visit(obj)
			}
		}
	}
	visit(profile)
	sort.Slice(operators, func(i, j int) bool { return operators[i]["seconds"].(float64) > operators[j]["seconds"].(float64) })
	return operators[:min(8, len(operators))]
}
