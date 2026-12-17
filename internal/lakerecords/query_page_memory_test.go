package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/queryspec"
)

// Inspect the exact failed fixture's persisted logical plan, not a hand-written
// approximation. Expired cursor state is read only as synthetic test evidence;
// this does not resume/authorize a public cursor or expose its signing key.
func TestRecordPageRetainedPhysicalPlan(t *testing.T) {
	if os.Getenv("LAKE_PAGE_PLAN_DIAGNOSTIC") != "1" {
		t.Skip("explicit retained plan diagnosis")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	control, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var wire []byte
	if err = control.QueryRowContext(ctx, "SELECT state FROM lake_admission.record_cursors WHERE namespace=$1 ORDER BY until_at DESC LIMIT 1", "preflight_1792189264997283105").Scan(&wire); err != nil {
		t.Fatal(err)
	}
	var state recordCursorState
	if err = json.Unmarshal(wire, &state); err != nil {
		t.Fatal(err)
	}
	cut := state.cut(nil)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{"SET extension_directory='/opt/duckdb/extensions'", "SET autoinstall_known_extensions=false", "SET threads=2", "SET memory_limit='256MB'", "SET max_temp_directory_size='512MB'", "LOAD httpfs; LOAD iceberg", "SET http_retries=0", "CREATE SECRET fixture_s3(TYPE S3,KEY_ID 'lake-local',SECRET 'lake-local-test-password',REGION 'us-east-1',ENDPOINT 'minio:9000',URL_STYLE 'path',USE_SSL false)"} {
		if _, err = db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	q, err := compileLakeQuery(cut, state.Catalog, state.Query.Plan, QueryLimits(state.Query.Limits))
	if err != nil {
		t.Fatal(err)
	}
	cut.projectedReady = map[string]bool{}
	for _, p := range q.probes {
		cut.projectedReady[p.side] = true
	}
	q, err = compileLakeQuery(cut, state.Catalog, state.Query.Plan, QueryLimits(state.Query.Limits))
	if err != nil {
		t.Fatal(err)
	}
	w := queryspec.RecordPageRequest{AfterID: "r000000", Limits: state.Query.Limits}
	if err = q.recordPageQuery(w); err != nil {
		t.Fatal(err)
	}
	defer q.cleanupStages(db)
	q, err = q.checkSources(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := bindQueryStatement(q.recordIntegrityText, q.args)
	if err != nil {
		t.Fatal(err)
	}
	var key, plan string
	if err = db.QueryRowContext(ctx, "EXPLAIN (FORMAT JSON) "+stmt.text, stmt.args...).Scan(&key, &plan); err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err = json.Compact(&compact, []byte(plan)); err != nil {
		t.Fatal(err)
	}
	t.Logf("retained_integrity_plan %s", compact.String())
}

// Small default regression, with a larger opt-in physical-memory fixture. Tiny
// row groups match the retained bucket layout; no table retains raw source bytes.
func TestRecordPageRepeatedParquetMemory(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec("SET memory_limit='256MB'; SET threads=2; SET max_temp_directory_size='512MB'"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	n := 512
	if os.Getenv("LAKE_PAGE_MEMORY_DIAGNOSTIC") == "1" {
		n = 8192
	}
	for i := 0; i < n; i += 64 {
		path := strings.ReplaceAll(filepath.Join(dir, fmt.Sprintf("part-%06d.parquet", i)), "'", "''")
		if _, err = db.Exec(fmt.Sprintf("COPY (SELECT lpad(i::VARCHAR,6,'0') record_id,encode(repeat(md5(i::VARCHAR),2048)) raw_bytes FROM range(%d,%d) t(i)) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD)", i, i+64, path)); err != nil {
			t.Fatal(err)
		}
	}
	source := "read_parquet('" + strings.ReplaceAll(filepath.Join(dir, "*.parquet"), "'", "''") + "')"
	if _, err = db.Exec("CREATE TEMP TABLE proof AS SELECT record_id id,sha256(raw_bytes) content_hash FROM " + source); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		q := querySQL{recordInvalid: "0"}
		q.prepareRecordPages(nil, "SELECT * FROM proof", source, []string{"SELECT 0 blocked"})
		w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 131072}}
		if err = q.recordPageQuery(w); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if err = ensureQueryRawDigest(context.Background(), db); err != nil {
				t.Fatal(err)
			}
			var key, plan string
			if err = db.QueryRow("EXPLAIN (FORMAT JSON) "+q.recordIntegrityText).Scan(&key, &plan); err != nil {
				t.Fatal(err)
			}
			assertRawHashBeforeJoins(t, plan)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		start := time.Now()
		out, err := executeRecordPage(ctx, db, q, QueryCut{}, w)
		cancel()
		if err != nil || len(out.Records) != 1 || out.Records[0].ID != "000000" || len(out.Records[0].Raw) != 65536 || !out.HasMore {
			t.Fatal("exact repeated page", i, err)
		}
		var engine int64
		if err = db.QueryRow("SELECT sum(memory_usage_bytes) FROM duckdb_memory()").Scan(&engine); err != nil {
			t.Fatal(err)
		}
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		status, _ := os.ReadFile("/proc/self/status")
		var rss []string
		for _, line := range strings.Split(string(status), "\n") {
			if strings.HasPrefix(line, "VmRSS:") || strings.HasPrefix(line, "RssAnon:") {
				rss = append(rss, line)
			}
		}
		t.Logf("iteration=%d ms=%d engine_bytes=%d go_heap_bytes=%d rss=%q", i, time.Since(start).Milliseconds(), engine, m.HeapAlloc, rss)
	}
}

// Guard the physical boundary, not just SQL spelling. The old pre-hash semijoin
// fails this even when a small fixture happens to fit in RAM.
func assertRawHashBeforeJoins(t *testing.T, plan string) {
	t.Helper()
	type node struct {
		Name     string
		Children []json.RawMessage
		Extra    map[string]any `json:"extra_info"`
	}
	var roots []json.RawMessage
	if err := json.Unmarshal([]byte(plan), &roots); err != nil {
		t.Fatal(err)
	}
	found := false
	var walk func(json.RawMessage, bool)
	walk = func(raw json.RawMessage, hashSource bool) {
		var n node
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatal(err)
		}
		if hashSource && strings.Contains(n.Name, "JOIN") {
			t.Fatalf("raw payload joined before hash compaction: %s", n.Name)
		}
		isHash := n.Name == "CTE" && n.Extra["CTE Name"] == "record_hashes"
		if isHash {
			found = true
		}
		for i, c := range n.Children {
			walk(c, hashSource || (isHash && i == 0))
		}
	}
	for _, r := range roots {
		walk(r, false)
	}
	if !found {
		t.Fatal("missing materialized compact hash boundary")
	}
}
