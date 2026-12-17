package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

type compactResult struct {
	AddedDeleteFiles                                                                             int
	WorkNS                                                                                       int64
	CommitMode                                                                                   string
	Kind                                                                                         string
	Scope                                                                                        string
	PlannedManifests, SelectedManifests, RemovedManifests, AddedManifests, VerifiedManifestFiles int
	PlanningIO, RewriteIO, CommitIO, TotalIO                                                     struct {
		MetadataCacheHits                    int
		Opens                                int
		ReadBytes, MetadataBytes, WriteBytes int64
		ManifestListBytes                    int64
	}
	Operation                                                                                  string
	Before, After                                                                              int64
	Replayed, Noop                                                                             bool
	PlannedDataFiles, PlannedDeleteFiles, RemovedDataFiles, AddedDataFiles, RemovedDeleteFiles int
	InputBytes, OutputBytes                                                                    int64
}

func compactCommand(ctx context.Context, warehouse, tableName, operation, endpoint string, extra ...string) *exec.Cmd {
	args := []string{"-warehouse", warehouse, "-table", strings.TrimPrefix(tableName, "lake.generic."), "-operation", operation, "-catalog", endpoint}
	if layout := os.Getenv("LAKE_COMPACTION_DATA_LAYOUT"); layout != "" {
		args = append(args, "-data-layout", layout)
	}
	args = append(args, extra...)
	binary := os.Getenv("LAKE_COMPACTION_TEST_BINARY")
	if binary == "" {
		binary = "lake-compact"
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT=http://minio:9000", "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=lake-local", "LAKE_MAINTENANCE_S3_SECRET=lake-local-test-password", "GOMAXPROCS=2")
	return cmd
}
func compactRun(t *testing.T, warehouse, tableName, operation string, extra ...string) compactResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	start := time.Now()
	b, err := compactCommand(ctx, warehouse, tableName, operation, "http://catalog:8181/catalog", extra...).CombinedOutput()
	// Whole CLI wall time includes process startup and race-runtime exit delay;
	// this is not an in-process scheduler service-time measurement.
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("compaction: %v %s", err, b)
	}
	var out compactResult
	if err = json.Unmarshal(b, &out); err != nil {
		t.Fatalf("compaction JSON: %v %s", err, b)
	}
	t.Logf("compaction_result %s", b)
	timing, err := json.Marshal(struct {
		Warehouse string        `json:"warehouse"`
		Job       string        `json:"job"`
		CLIWallMS float64       `json:"cli_wall_ms"`
		Result    compactResult `json:"result"`
	}{warehouse, operation, float64(elapsed) / float64(time.Millisecond), out})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("maintenance_job %s", timing)
	return out
}

// Full-column semantic fingerprint: includes raw bytes, complete profiles,
// projection values/states/proofs, revisions, tombstones and operation identity.
func compactRows(t *testing.T, warehouse string, state batchTableState) map[string][32]byte {
	t.Helper()
	ctx := context.Background()
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	return compactQueryRows(t, ctx, db, `SELECT * FROM iceberg_scan(?,snapshot_from_id:=?)`, state.path, state.snapshot)
}

func compactQueryRows(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) map[string][32]byte {
	t.Helper()
	// Hash every native value outside the engine, one row at a time. Engine-side
	// to_json of the entire wide row adds vector-sized serialization buffers.
	// The SQL driver may still materialize the native result: large-population
	// callers must bound each query, as the layout control does per file.
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	idIndex := -1
	for i, name := range columns {
		if name == "record_id" {
			idIndex = i
		}
	}
	if idIndex < 0 {
		t.Fatal("missing record identity")
	}
	out := map[string][32]byte{}
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err = rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		id, ok := values[idIndex].(string)
		if !ok {
			t.Fatal("invalid record identity", values[idIndex])
		}
		wire, err := json.Marshal(struct {
			Columns []string
			Values  []any
		}{columns, values})
		if err != nil {
			t.Fatal(err)
		}
		if _, exists := out[id]; exists {
			t.Fatal("duplicate compacted ID")
		}
		out[id] = sha256.Sum256(wire)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
func assertCompactRows(t *testing.T, warehouse string, state batchTableState, want map[string][32]byte) {
	t.Helper()
	if !reflect.DeepEqual(compactRows(t, warehouse, state), want) {
		t.Fatal("compaction changed row evidence/raw/profile/projections")
	}
}

func TestLakeCompaction(t *testing.T) {
	testLakeRewrite(t, "data")
}

func TestLakeLargerCompaction(t *testing.T) {
	t.Setenv("LAKE_COMPACTION_DATA_LAYOUT", "larger-v1")
	testLakeRewrite(t, "data")
}

func TestLakeLargerCompactionConflictAndRecovery(t *testing.T) {
	t.Setenv("LAKE_COMPACTION_DATA_LAYOUT", "larger-v1")
	testLakeRewriteConflictAndRecovery(t, "data")
}

func TestLakeManifestRewrite(t *testing.T) {
	testLakeRewrite(t, "manifests")
}

func testLakeRewrite(t *testing.T, kind string) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, control, s, _, c := queueFixture(t)
	s, err := s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	raw := map[string]map[string]string{c.CollectionID: {}}
	for start := 0; start < 64; start += 8 {
		var writes []lakerecords.Write
		for i := start; i < start+8; i++ {
			id := fmt.Sprint(i)
			b := workloadRaw(i, 0)
			raw[c.CollectionID][id] = b
			writes = append(writes, newQueueWrite(t, a, c, id, b))
		}
		publishQueue(t, a, writes...)
	}
	// One change per original data file: a shared position delete may span files
	// outside the later two-file rewrite. Include a logical tombstone as well.
	var changes []lakerecords.Write
	for i := 0; i < 64; i += 8 {
		b := workloadRaw(i, 1)
		w := newQueueWrite(t, a, c, fmt.Sprint(i), b)
		raw[c.CollectionID][w.Key.RecordID] = b
		if i == 0 {
			w.Delete = true
			w.Raw = nil
			delete(raw[c.CollectionID], w.Key.RecordID)
		}
		changes = append(changes, w)
	}
	publishQueue(t, a, changes...)
	before := batchState(t, warehouse)
	want := compactRows(t, warehouse, before)
	// Budget failure must occur in planning, before any catalog publication.
	b, e := compactCommand(ctx, warehouse, before.table, "budget", "http://catalog:8181/catalog", "-kind", kind, "-metadata-budget", "1").CombinedOutput()
	if e == nil || !strings.Contains(string(b), "budget exhausted") || batchState(t, warehouse).snapshot != before.snapshot {
		t.Fatalf("budget failure: %v %s", e, b)
	}
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	base := workloadCatalog(c.TenantID).Collections["devices"]
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: base}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
	plans := []lakerecords.QueryPlan{
		{Collection: c.CollectionID, Output: "left", Mode: "sum", SumField: "amount", GroupBy: []string{"region", "flag"}},
		{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "department", `"sales"`), lakeEq("left", "product", `"editor"`), lakeEq("left", "version", `"8"`)}},
		{Relation: "self", Output: "left", Mode: "sum", SumField: "amount", GroupBy: []string{"region"}},
	}
	files := manifestLiveFiles(t, warehouse, before)
	r := compactRun(t, warehouse, before.table, "partial", "-data-files", "2", "-kind", kind)
	if r.Before != before.snapshot || r.After == r.Before || kind == "data" && (r.RemovedDataFiles != 2 || r.AddedDataFiles != 1) {
		t.Fatalf("bounded rewrite: %+v", r)
	}
	after := batchState(t, warehouse)
	if kind == "manifests" {
		if r.RemovedManifests < 2 || r.AddedManifests != 1 || r.VerifiedManifestFiles < 2 || r.TotalIO.ReadBytes != r.TotalIO.MetadataBytes || !reflect.DeepEqual(files, manifestLiveFiles(t, warehouse, after)) {
			t.Fatalf("metadata-only rewrite: %+v", r)
		}
	}
	assertCompactRows(t, warehouse, after, want)
	assertCompactRows(t, warehouse, before, want)
	replay := compactRun(t, warehouse, before.table, "partial", "-data-files", "2", "-kind", kind)
	if !replay.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
		t.Fatal("duplicate rewrite")
	}
	if os.Getenv("LAKE_COMPACTION_DATA_LAYOUT") != "" {
		b, e := compactCommand(ctx, warehouse, before.table, "partial", "http://catalog:8181/catalog", "-data-layout", "").CombinedOutput()
		if e == nil || !strings.Contains(string(b), "another data layout") || batchState(t, warehouse).snapshot != after.snapshot {
			t.Fatalf("cross-policy replay: %v %s", e, b)
		}
	}
	if kind == "manifests" {
		b, e := compactCommand(ctx, warehouse, before.table, "partial", "http://catalog:8181/catalog", "-kind", "data").CombinedOutput()
		if e == nil || !strings.Contains(string(b), "another operation kind") || batchState(t, warehouse).snapshot != after.snapshot {
			t.Fatalf("cross-kind replay: %v %s", e, b)
		}
	}
	fresh, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		for _, view := range []lakerecords.QueryCut{cut, fresh} {
			got, e := reader.Execute(ctx, view, cat, p, lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20})
			if e != nil {
				t.Fatal(e)
			}
			assertQueryAnswer(t, got, queryOracle(t, raw, cat, p))
		}
	}
	for i := 0; i < 8; i++ {
		r = compactRun(t, warehouse, before.table, fmt.Sprintf("finish-%d", i), "-kind", kind)
		if r.Noop {
			break
		}
		if i == 7 {
			t.Fatal("compaction did not converge")
		}
	}
	assertCompactRows(t, warehouse, batchState(t, warehouse), want)
	assertCompactRows(t, warehouse, before, want)
	// Return ownership to DuckDB after the Go rewrite: replace, delete and insert
	// through normal admission, then check both the new answer and the old cut.
	replacement := newQueueWrite(t, a, c, "1", workloadRaw(1, 9))
	deletion := newQueueWrite(t, a, c, "2", "")
	deletion.Delete = true
	deletion.Raw = nil
	insertion := newQueueWrite(t, a, c, "new", workloadRaw(100, 9))
	publishQueue(t, a, replacement, deletion, insertion)
	raw[c.CollectionID]["1"] = string(replacement.Raw)
	delete(raw[c.CollectionID], "2")
	raw[c.CollectionID]["new"] = string(insertion.Raw)
	latest, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		got, e := reader.Execute(ctx, latest, cat, p, lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20})
		if e != nil {
			t.Fatal(e)
		}
		assertQueryAnswer(t, got, queryOracle(t, raw, cat, p))
	}
	assertCompactRows(t, warehouse, before, want)
	t.Logf("bounded partial/full compaction, shared delete safety, tombstones, all-column fingerprints, held/fresh nested/grouped/compound queries and same-job replay; warehouse=%s", warehouse)
}

func TestLakeCompactionConflictAndRecovery(t *testing.T) {
	testLakeRewriteConflictAndRecovery(t, "data")
}

func TestLakeManifestConflictAndRecovery(t *testing.T) {
	testLakeRewriteConflictAndRecovery(t, "manifests")
}

func testLakeRewriteConflictAndRecovery(t *testing.T, kind string) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost=%v", lost), func(t *testing.T) {
			warehouse, _, _, a, c := queueFixture(t)
			for i := 0; i < 4; i++ {
				publishQueue(t, a, newQueueWrite(t, a, c, fmt.Sprint(i), workloadRaw(i, 0)))
			}
			before := batchState(t, warehouse)
			held := compactRows(t, warehouse, before)
			want := held
			var caught atomic.Int32
			entered, release := make(chan struct{}), make(chan struct{})
			var released sync.Once
			unblock := func() { released.Do(func() { close(release) }) }
			defer unblock()
			endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
				if !lost && r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") && caught.CompareAndSwap(0, 1) {
					close(entered)
					<-release
				}
				return true
			}, func(resp *http.Response) error {
				if lost && resp.Request.Method == "POST" && strings.Contains(resp.Request.URL.Path, "/tables/") && resp.StatusCode == 200 && caught.CompareAndSwap(0, 1) {
					resp.Body.Close()
					return fmt.Errorf("injected compaction response loss")
				}
				return nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			type outcome struct {
				b []byte
				e error
			}
			done := make(chan outcome, 1)
			go func() {
				b, e := compactCommand(ctx, warehouse, before.table, "frozen", endpoint, "-kind", kind).CombinedOutput()
				done <- outcome{b, e}
			}()
			if !lost {
				select {
				case <-entered:
				case out := <-done:
					t.Fatalf("rewrite failed before commit: %v %s", out.e, out.b)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// Reader remains independent while a rewrite is staged.
				assertCompactRows(t, warehouse, before, held)
				w := newQueueWrite(t, a, c, "0", workloadRaw(0, 7))
				d := newQueueWrite(t, a, c, "1", "")
				d.Delete = true
				publishQueue(t, a, w, d)
				want = compactRows(t, warehouse, batchState(t, warehouse))
				unblock()
			}
			out := <-done
			if out.e == nil || caught.Load() != 1 {
				t.Fatalf("fault not observed: %v %s", out.e, out.b)
			}
			after := batchState(t, warehouse)
			assertCompactRows(t, warehouse, after, want)
			if lost {
				if !strings.Contains(string(out.b), "unknown") || after.snapshot == before.snapshot {
					t.Fatalf("unknown commit: %s", out.b)
				}
				r := compactRun(t, warehouse, before.table, "frozen", "-kind", kind)
				if !r.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
					t.Fatal("unknown response replay rewrote")
				}
				assertCompactRows(t, warehouse, after, held)
			} else {
				if !strings.Contains(string(out.b), "snapshot conflict") {
					t.Fatalf("stale rewrite: %s", out.b)
				}
				r := compactRun(t, warehouse, before.table, "replanned", "-kind", kind)
				if r.Noop {
					t.Fatal("expected rewrite")
				}
				assertCompactRows(t, warehouse, batchState(t, warehouse), want)
			}
			assertCompactRows(t, warehouse, before, held)
			t.Logf("fault lost=%v retained=%s", lost, warehouse)
		})
	}
}
