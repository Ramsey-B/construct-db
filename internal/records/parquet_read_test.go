package records

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func compareReadRoutes(t *testing.T, s *Store, p Plan) QueryResult {
	t.Helper()
	if err := s.SetQueryReadMode("heads"); err != nil {
		t.Fatal(err)
	}
	a, err := s.ExecuteQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	b, err := s.ExecuteQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.Count, b.Count) || !reflect.DeepEqual(a.Groups, b.Groups) || !reflect.DeepEqual(a.Records, b.Records) || a.Exact != b.Exact || a.Truncated != b.Truncated || a.Plan.SnapshotID != b.Plan.SnapshotID {
		t.Fatalf("route disagreement:\nheads %+v\nparquet %+v", a, b)
	}
	if b.ExecutionRoute != "duckdb-parquet-overlay" {
		t.Fatal(b.ExecutionRoute)
	}
	return b
}

func parquetGoldenPlans(t *testing.T, s *Store) []Plan {
	t.Helper()
	role, array := groupFields(t, s, `$["groups"][*]["role"]`)
	name := Field{FieldID: fieldID("t", role.CohortID, `$["groups"][*]["name"]`)}
	n, _ := groupFields(t, s, `$["n"]`)
	osField, _ := groupFields(t, s, `$["os"]`)
	tag, tags := groupFields(t, s, `$["tags"][*]`)
	match := &Predicate{And: []*Predicate{leaf(name, "eq", `"Finance"`), leaf(role, "eq", `"Admin"`)}}
	any := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}
	plans := []Plan{planCount(nil), planCount(any), planCount(&Predicate{ArrayNone: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: match}}), planCount(&Predicate{Not: any}), planCount(leaf(array, "array_length_gte", "1")), planCount(leaf(array, "array_is_empty", "")), planCount(leaf(array, "missing", "")), planCount(leaf(array, "is_null", "")), planCount(leaf(n, "gte", "0.123456789123456782")), planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: tags.FieldID, Where: leaf(tag, "eq", "1")}})}
	for _, a := range []*Aggregate{
		{Op: "element_count", ArrayFieldID: array.FieldID, Where: match},
		{Op: "group_records", GroupFieldID: osField.FieldID},
		{Op: "group_records", GroupFieldID: n.FieldID},
		{Op: "group_array_elements", ArrayFieldID: array.FieldID, GroupFieldID: role.FieldID, Where: leaf(name, "eq", `"Finance"`)},
		{Op: "group_array_elements", ArrayFieldID: tags.FieldID, GroupFieldID: tag.FieldID},
	} {
		p := planCount(nil)
		p.Aggregate = a
		plans = append(plans, p)
	}
	p := planCount(nil)
	p.Aggregate = nil
	plans = append(plans, p)
	p.Limits.MaxRows = 1
	plans = append(plans, p)
	p = planCount(nil)
	p.Scope.Collections = []string{"absent"}
	plans = append(plans, p)
	p = planCount(nil)
	p.Scope.CohortIDs = []string{role.CohortID}
	plans = append(plans, p)
	return plans
}

func TestParquetReadGoldenLifecycle(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	a := `{"os":"Linux","n":0.123456789123456781,"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}],"tags":[1,"1",null,true,1]}`
	b := `{"os":"Windows","n":0.123456789123456782,"groups":[{"name":"Finance","role":"Admin"},{"name":"Finance","role":"Admin"}],"tags":[1,false]}`
	put(t, s, "t", "a", a)
	put(t, s, "t", "b", b)
	put(t, s, "t", "empty", `{"os":null,"n":null,"groups":[],"tags":[]}`)
	put(t, s, "t", "missing", `{}`)
	put(t, s, "t", "null", `{"groups":null,"tags":null}`)
	put(t, s, "other", "hidden", a)
	check := func() {
		for i, p := range parquetGoldenPlans(t, s) {
			t.Run(fmt.Sprint(i), func(t *testing.T) { compareReadRoutes(t, s, p) })
		}
	}
	check()
	before, err := s.ValidateQuery(context.Background(), planCount(nil))
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Flush(context.Background(), ExportConfig{Destination: cfg.Destination, MaxRows: 2, MaxBytes: 64 * 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	check()
	mixed := compareReadRoutes(t, s, before.Plan)
	if mixed.ParquetFiles != 1 || mixed.OverlayRecords != 3 {
		t.Fatalf("mixed source: %+v", mixed)
	}
	for {
		out, err := s.Flush(context.Background(), ExportConfig{Destination: cfg.Destination, MaxRows: 2, MaxBytes: 64 * 1024 * 1024})
		if err != nil {
			t.Fatal(err)
		}
		if out == nil {
			break
		}
	}
	check()
	if out := compareReadRoutes(t, s, planCount(nil)); out.OverlayRecords != 0 {
		t.Fatal(out)
	}
	// New revisions shadow archived ones immediately; deletes never resurrect.
	put(t, s, "t", "a", b)
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "b"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	// First file now contains history only. Its loss must not affect current queries.
	oldPath := strings.TrimSuffix(first.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(oldPath, oldPath+".test-hidden"); err != nil {
		t.Fatal(err)
	}
	check()
	if err = os.Rename(oldPath+".test-hidden", oldPath); err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	check()
	bound, err := s.ValidateQuery(context.Background(), planCount(nil))
	if err != nil {
		t.Fatal(err)
	}
	cfg.HistoryRetention = 0
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	check()
	compareReadRoutes(t, s, bound.Plan)
	put(t, s, "t", "b", a)
	check()
}

func TestParquetIntegrityFailuresAndNoFallback(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"n":0.123456789123456781}`)
	file := archive(t, s, cfg)
	dest := strings.TrimSuffix(file.Manifest, ".manifest.json")
	compareReadRoutes(t, s, planCount(nil))
	if err := os.Rename(dest+".parquet", dest+".saved"); err != nil {
		t.Fatal(err)
	}
	_, err := s.ExecuteQuery(context.Background(), planCount(nil))
	assertCode(t, err, "archive_unavailable")
	if err = os.Rename(dest+".saved", dest+".parquet"); err != nil {
		t.Fatal(err)
	}
	for _, selectSQL := range []string{
		`SELECT tenant_id,record_id,revision,snapshot,payload_hash,CAST('null' AS JSON) AS data,CAST(metadata AS JSON) AS metadata,deleted,ingested_at,source_observed_at FROM revisions`,
		`SELECT tenant_id,record_id,revision,snapshot,payload_hash,CAST(data AS JSON) AS data,CAST(metadata AS JSON) AS metadata,deleted,ingested_at,source_observed_at FROM revisions WHERE FALSE`,
		`SELECT tenant_id,record_id,revision,snapshot,payload_hash,CAST(data AS JSON) AS data,CAST(metadata AS JSON) AS metadata,deleted,ingested_at,source_observed_at FROM revisions CROSS JOIN range(2)`,
	} {
		if _, err = s.db.Exec("COPY (" + selectSQL + ") TO " + literal(dest+".parquet") + " (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		_, err = s.ExecuteQuery(context.Background(), planCount(nil))
		assertCode(t, err, "archive_mismatch")
	}
	if err = s.SetQueryReadMode("heads"); err != nil {
		t.Fatal(err)
	}
	countPlan(t, s, planCount(nil), 1) // reference mode is an explicit operator decision
	if err = s.SetQueryReadMode("automatic-silent-fallback"); err == nil {
		t.Fatal("invalid mode accepted")
	}
}

func TestParquetHistoryBudgetAndScope(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	for i := 0; i < 10; i++ {
		put(t, s, "t", "r", fmt.Sprintf(`{"n":%d}`, i))
	}
	archive(t, s, cfg)
	p := planCount(nil)
	p.Limits.MaxScanBytes = 10000
	if err := s.SetQueryReadMode("heads"); err != nil {
		t.Fatal(err)
	}
	countPlan(t, s, p, 1)
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	_, err := s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxScanBytes = 0
	v, err := s.ValidateQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if v.EstimatedArchiveBytes < 40000 || v.EstimatedScanBytes < 80000 {
		t.Fatalf("history was not charged: %+v", v)
	}
	cfg.HistoryRetention = 0
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	v2, err := s.ValidateQuery(context.Background(), p)
	if err != nil || v2.EstimatedArchiveBytes >= v.EstimatedArchiveBytes {
		t.Fatalf("compaction didn't reduce input: %+v %v", v2, err)
	}
	// Collections are dataset scopes; never select another collection's files.
	_, err = s.Write(context.Background(), "t", []Input{{RecordID: "scoped", Data: json.RawMessage(`{"n":1}`), Metadata: json.RawMessage(`{"collection":"devices"}`)}}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	p.Scope.Collections = []string{"devices"}
	v3 := compareReadRoutes(t, s, p)
	if v3.ParquetFiles != 0 || v3.OverlayRecords != 1 {
		t.Fatal(v3)
	}
}

func TestParquetStagedOverlayAndPointerValidation(t *testing.T) {
	s := newStore(t)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `true`)
	id := strings.Repeat("b", 32)
	dest := cfg.Destination + "/" + id
	if _, err := s.db.Exec("INSERT INTO flush_batches VALUES (?,'t',1,?,'staged','now',NULL)", id, dest); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("UPDATE revisions SET flush_batch=?", id); err != nil {
		t.Fatal(err)
	}
	out := compareReadRoutes(t, s, planCount(nil))
	if out.ParquetFiles != 0 || out.OverlayRecords != 1 {
		t.Fatal(out)
	}
	if _, err := s.db.Exec("UPDATE flush_batches SET state='retired'"); err != nil {
		t.Fatal(err)
	}
	_, err := s.ExecuteQuery(context.Background(), planCount(nil))
	assertCode(t, err, "archive_mismatch")
}

func TestParquetFileFanoutLimit(t *testing.T) {
	s := newStore(t)
	for i := 0; i < 129; i++ {
		put(t, s, "t", fmt.Sprint(i), `1`)
		id := fmt.Sprintf("%032x", i)
		if _, err := s.db.Exec("INSERT INTO flush_batches VALUES (?,'t',1,?,'published',?,?)", id, "/not-read/batches/"+id, time.Now().UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.Exec("UPDATE revisions SET flush_batch=? WHERE record_id=?", id, fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	_, err := s.ValidateQuery(context.Background(), planCount(nil))
	assertCode(t, err, "budget_exceeded")
}

func TestParquetS3AndRestart(t *testing.T) {
	endpoint := os.Getenv("TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("Compose supplies MinIO")
	}
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	configure := func() {
		t.Helper()
		if err := s.ConfigureS3(context.Background(), endpoint, os.Getenv("TEST_S3_ACCESS_KEY"), os.Getenv("TEST_S3_SECRET_KEY"), "us-east-1"); err != nil {
			t.Fatal(err)
		}
	}
	configure()
	cfg := maintenanceConfig(t)
	cfg.Destination = "s3://" + os.Getenv("TEST_S3_BUCKET") + "/query-" + fmt.Sprintf("%x", randBytes())
	put(t, s, "t", "r", `{"n":0.123456789123456781}`)
	archive(t, s, cfg)
	compareReadRoutes(t, s, planCount(nil))
	comparePointRoutes(t, s, "t", "r")
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	configure()
	out := compareReadRoutes(t, s, planCount(nil))
	if out.ParquetFiles != 1 {
		t.Fatal(out)
	}
	compareReadRoutes(t, s, Plan{PlanVersion: 1, TenantID: "t"})
	comparePointRoutes(t, s, "t", "r")
	put(t, s, "t", "r", `{"n":0.123456789123456782}`)
	compareReadRoutes(t, s, planCount(nil))
	comparePointRoutes(t, s, "t", "r")
	archive(t, s, cfg)
	cfg.HistoryRetention = 0
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, planCount(nil))
	comparePointRoutes(t, s, "t", "r")
}
