package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Physical HTTP-range regression, not a capacity claim: a compiled selective
// query must reach the native Parquet filter and read fewer bytes than the same
// published query selecting every row. Each arm uses a fresh engine connection.
func TestPublishedQueryPruning(t *testing.T) {
	publishedQueryPruning(t, false)
}

func TestPublishedRecordSelectionPruning(t *testing.T) {
	publishedQueryPruning(t, true)
}

func publishedQueryPruning(t *testing.T, selection bool) {
	ctx := context.Background()
	db := stageTestDB(t)
	loadHTTP := func(db *sql.DB) error {
		if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
			if _, err := db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
				return err
			}
		}
		_, err := db.Exec("LOAD httpfs; SET enable_external_file_cache=false")
		return err
	}
	if err := loadHTTP(db); err != nil {
		t.Skipf("requires cached httpfs; run the container qualification arm: %v", err)
	}
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	doc := `{"n":7}`
	if selection {
		layout[0].Type = "string"
		doc = `{"n":"m"}`
	}
	s, _, source := projectionExecutionFixture(t, db, layout, []string{doc}, 1, "c")
	const population = 270000
	columns := queryspec.ScalarArtifactColumns(layout)
	for i, name := range columns {
		switch name {
		case "record_id":
			columns[i] = "lpad(i::VARCHAR,9,'0') record_id"
		case "p_0001":
			columns[i] = "i::BIGINT p_0001"
			if selection {
				// High-cardinality unsorted values avoid dictionary elimination
				// already solving the baseline; every group's range spans 'm'.
				columns[i] = "CASE WHEN i<3 THEN 'm' ELSE chr(97+(i%26)::INTEGER)||md5(i::VARCHAR) END p_0001"
			}
		}
	}
	q := querySQL{}
	expanded := "SELECT " + strings.Join(columns, ",") + ",NULL::BLOB raw_bytes FROM " + source + " CROSS JOIN range(" + fmt.Sprint(population) + ") r(i)"
	input := "(WITH expanded AS (" + expanded + ") SELECT * REPLACE (" + q.projectionProof(layout[0], "") + " AS p_0001_h) FROM expanded)"
	file := filepath.Join(t.TempDir(), "prunable.parquet")
	var evidence projectionFieldEvidence
	if n, err := writeScalarArtifact(ctx, db, input, q.args, file, layout, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Fields: &evidence}); err != nil || n != population {
		t.Fatal(n, err)
	}
	s.projectionArtifact.RowCount = population
	var err error
	s.fieldContracts, err = admitProjectionFieldContracts(*s.projectionArtifact, layout, &evidence)
	if err != nil {
		t.Fatal(err)
	}
	s.publication, err = queryspec.NewPreparedPublication(*s.projectionArtifact, layout, "t", "c")
	if err != nil {
		t.Fatal(err)
	}
	var groups int
	if err := db.QueryRow("SELECT count(*) FROM parquet_metadata(?) WHERE path_in_schema='p_0001'", file).Scan(&groups); err != nil || groups < 2 {
		t.Fatal(groups, err)
	}
	catalog := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: map[string]QueryField{"n": layout[0].Field()}}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": s}, projectedReady: map[string]bool{"left": true}}
	limits := QueryLimits{Rows: 10, Bytes: 4096}
	// Local mmap reads are not included in DuckDB's byte counter. Count actual
	// HTTP response bytes instead, including range/footer requests, as a small
	// object-storage transport oracle. The real S3 path has a separate live gate.
	var transferred atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, err := os.Open(file)
		if err != nil {
			http.Error(w, "missing object", http.StatusNotFound)
			return
		}
		defer f.Close()
		http.ServeContent(&countedParquetResponse{ResponseWriter: w, bytes: &transferred}, r, "prunable.parquet", time.Time{}, f)
	}))
	defer server.Close()
	reads := map[string]int64{}
	for _, arm := range []struct {
		name, op, value string
		count           int64
	}{{"full", "gt", "-1", population}, {"selective", "lt", "3", 3}} {
		reader := stageTestDB(t)
		reader.SetMaxOpenConns(1)
		if err := loadHTTP(reader); err != nil {
			t.Fatal("cached httpfs extension required", err)
		}
		plan := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "n", Op: arm.op, Value: []byte(arm.value)}}}
		if selection {
			arm.count = 3
			plan = QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "count", Predicates: []QueryPredicate{{Side: "c", Field: "n", Op: "eq", Value: []byte(`"m"`)}}}
			cut.projectedReady = map[string]bool{"n0": true}
			selected := s
			if arm.name == "selective" {
				selected.selection, err = queryspec.NewRecordSelection("t", "c", s.TableUUID, s.SnapshotID, plan.Predicates[0], layout[0].Field(), []string{"000000000", "000000001", "000000002"})
				if err != nil {
					t.Fatal(err)
				}
			}
			cut.tables["c"] = selected
		}
		compiled, err := compileLakeQuery(cut, catalog, plan, limits)
		if err != nil || len(compiled.checks) != 0 {
			t.Fatal("published query compiled with audits", err, len(compiled.checks))
		}
		for i, arg := range compiled.args {
			if arg == s.projectionArtifact.Location {
				compiled.args[i] = server.URL + "/prunable.parquet"
			}
		}
		profile := filepath.Join(t.TempDir(), "query.json")
		transferred.Store(0)
		if _, err := reader.Exec("SET enable_profiling='json'; SET profiling_output=" + bulkSQLLiteral(profile)); err != nil {
			t.Fatal(err)
		}
		out, err := executeLakeQuery(ctx, reader, compiled, cut, plan, limits)
		if err != nil || !out.Complete || out.Count != arm.count {
			t.Fatal(arm.name, out, err)
		}
		if _, err := reader.Exec("PRAGMA disable_profiling"); err != nil {
			t.Fatal(err)
		}
		wire, err := os.ReadFile(profile)
		var metrics map[string]any
		if err != nil || json.Unmarshal(wire, &metrics) != nil {
			t.Fatal("profile missing", err)
		}
		reads[arm.name] = transferred.Load()
		operators := preparedCostOperators(metrics)
		t.Logf("published_pruning arm=%s rows=%d http_bytes=%d groups=%d operators=%s", arm.name, out.Count, reads[arm.name], groups, mustJSON(operators))
		if !selection && arm.name == "selective" && !strings.Contains(string(wire), "p_0001&lt;3") && !strings.Contains(string(wire), "p_0001<3") && !strings.Contains(string(wire), `p_0001\u003c3`) {
			t.Fatal("native Parquet predicate missing", string(wire))
		}
	}
	if reads["selective"] <= 0 || reads["selective"] >= reads["full"] {
		t.Fatal("selective read did not prune bytes", reads)
	}
}

type countedParquetResponse struct {
	http.ResponseWriter
	bytes *atomic.Int64
}

func (w *countedParquetResponse) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytes.Add(int64(n))
	return n, err
}
