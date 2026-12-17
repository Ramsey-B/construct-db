package records

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func enableOptimizer(t *testing.T, s *Store) {
	t.Helper()
	if err := s.ConfigureOptimizer(OptimizerConfig{Enabled: true, MinQueries: 3}); err != nil {
		t.Fatal(err)
	}
}
func optimizePasses(t *testing.T, s *Store, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := s.Optimize(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
func train(t *testing.T, s *Store, p Plan) {
	t.Helper()
	for i := 0; i < 3; i++ {
		if _, err := s.ExecuteQuery(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOptimizerPromotionAndLifecycle(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "a", `{"os":"Linux","groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	first := archive(t, s, cfg)
	put(t, s, "t", "b", `{"os":"Windows","groups":[{"name":"Finance","role":"Admin"}]}`)
	archive(t, s, cfg)
	f := fieldsByPath(t, s, "t")
	p := planCount(leaf(f[`$["os"]`], "eq", `"Windows"`))
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ValidateQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err = s.ValidateQuery(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
	optimizePasses(t, s, 3)
	st, _ := s.Status(context.Background())
	if st.Optimizer.TrackedFields != 0 {
		t.Fatal("validation trained optimizer", st)
	}
	train(t, s, p)
	optimizePasses(t, s, 3)
	bounded := p
	bounded.Aggregate = nil
	bounded.Where = nil
	bounded.Limits.MaxRows = 1
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	truncated, err := s.ExecuteQuery(ctx, bounded)
	cancel()
	if err != nil || !truncated.Truncated {
		t.Fatalf("telemetry blocked a truncated cursor: %+v %v", truncated, err)
	}
	after := compareReadRoutes(t, s, before.Plan)
	if after.ParquetFilesConsidered != 2 || after.ParquetFilesPruned != 1 || after.ParquetFiles != 1 || after.EstimatedArchiveBytes >= before.EstimatedArchiveBytes {
		t.Fatalf("no pruning benefit: %+v", after)
	}
	// A proven-negative file isn't opened, but a required file still fails closed.
	path := strings.TrimSuffix(first.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, p)
	if err = os.Rename(path+".hidden", path); err != nil {
		t.Fatal(err)
	}
	array := f[`$["groups"]`]
	name := f[`$["groups"][*]["name"]`]
	role := f[`$["groups"][*]["role"]`]
	any := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: &Predicate{And: []*Predicate{leaf(name, "eq", `"Finance"`), leaf(role, "eq", `"Admin"`)}}}}
	for _, where := range []*Predicate{
		{And: []*Predicate{p.Where, any}},
		{Or: []*Predicate{p.Where, any}},
		{Not: p.Where},
		{Or: []*Predicate{p.Where, leaf(f[`$["os"]`], "eq", `"Linux"`)}},
		{Or: []*Predicate{leaf(f[`$["os"]`], "eq", `"absent"`), leaf(f[`$["os"]`], "eq", `"absent2"`)}},
		any,
	} {
		compareReadRoutes(t, s, planCount(where))
	}
	all := p
	all.Where = leaf(f[`$["os"]`], "eq", `"absent"`)
	if out := compareReadRoutes(t, s, all); out.ParquetFiles != 0 || out.ParquetFilesPruned != 2 || *out.Count != 0 {
		t.Fatal(out)
	}
	all.Aggregate = nil
	compareReadRoutes(t, s, all)
	grouped := p
	grouped.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: f[`$["os"]`].FieldID}
	compareReadRoutes(t, s, grouped)
	put(t, s, "t", "a", `{"os":"Windows","groups":[]}`) // new local revision must survive pruning of old file
	if out := compareReadRoutes(t, s, p); *out.Count != 2 || out.OverlayRecords != 1 {
		t.Fatal(out)
	}
	archive(t, s, cfg)
	compareReadRoutes(t, s, p) // unknown new file is retained
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "b"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	p = planCount(leaf(fieldsByPath(t, s, "t")[`$["os"]`], "eq", `"Windows"`))
	compareReadRoutes(t, s, p)
	archive(t, s, cfg)
	cfg.HistoryRetention = 0
	if err = s.Maintain(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	compareReadRoutes(t, s, p)
	optimizePasses(t, s, 3)
	compareReadRoutes(t, s, p)
	put(t, s, "t", "b", `{"os":"Windows"}`)
	compareReadRoutes(t, s, p)
}

func TestOptimizerBoundsTypesAndUnknownSummaries(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	for i := 0; i < 129; i++ {
		put(t, s, "t", fmt.Sprint(i), fmt.Sprintf(`{"value":"v%d","flag":false,"n":%d,"a/b":{"~key":"literal"}}`, i, i))
	}
	archive(t, s, cfg)
	put(t, s, "t", "bool", `{"value":true,"flag":true,"n":1,"a/b":{"~key":"other"}}`)
	archive(t, s, cfg)
	f := fieldsByPath(t, s, "t")
	for _, p := range []Plan{planCount(leaf(f[`$["value"]`], "eq", `"absent"`)), planCount(leaf(f[`$["flag"]`], "eq", "true")), planCount(leaf(f[`$["a/b"]["~key"]`], "eq", `"other"`))} {
		train(t, s, p)
	}
	optimizePasses(t, s, 8)
	p := planCount(leaf(f[`$["value"]`], "eq", `"absent"`))
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 || out.ParquetFiles != 1 {
		t.Fatal("overflow summary falsely proved absence", out)
	}
	compareReadRoutes(t, s, planCount(leaf(f[`$["value"]`], "eq", "true")))
	for _, p := range []Plan{planCount(leaf(f[`$["flag"]`], "eq", "true")), planCount(leaf(f[`$["a/b"]["~key"]`], "eq", `"other"`)), planCount(leaf(f[`$["n"]`], "eq", "1"))} {
		compareReadRoutes(t, s, p)
	}
	// A malformed summary must never act like an empty set.
	if _, err := s.db.Exec(`UPDATE file_synopses SET tokens='null'`); err != nil {
		t.Fatal(err)
	}
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 0 {
		t.Fatal(out)
	}
	// Inactive telemetry and summaries are automatically retired together.
	if _, err := s.db.Exec(`UPDATE query_workload SET last_seen=?`, time.Now().Add(-25*time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	optimizePasses(t, s, 1)
	st, _ := s.Status(context.Background())
	if st.Optimizer.TrackedFields != 0 || st.Optimizer.Summaries != 0 {
		t.Fatal(st)
	}
}

func TestOptimizerRestartPauseAndFailedQueries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	enableOptimizer(t, s)
	put(t, s, "t", "r", `{"value":"present"}`)
	file := archive(t, s, cfg)
	f := fieldsByPath(t, s, "t")
	p := planCount(leaf(f[`$["value"]`], "eq", `"absent"`))
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	archivePath := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(archivePath, archivePath+".hidden"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_, err = s.ExecuteQuery(context.Background(), p)
		assertCode(t, err, "archive_unavailable")
	}
	st, _ := s.Status(context.Background())
	if st.Optimizer.Queries != 0 || st.Optimizer.TrackedFields != 0 {
		t.Fatal(st)
	}
	if err = os.Rename(archivePath+".hidden", archivePath); err != nil {
		t.Fatal(err)
	}
	train(t, s, p)
	if err = s.ConfigureOptimizer(OptimizerConfig{Enabled: true, MinQueries: 3, MinAge: time.Hour}); err != nil {
		t.Fatal(err)
	}
	optimizePasses(t, s, 1)
	st, _ = s.Status(context.Background())
	if st.Optimizer.Summaries != 0 {
		t.Fatal("stability gate bypassed")
	}
	enableOptimizer(t, s)
	optimizePasses(t, s, 1)
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	enableOptimizer(t, s)
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 1 {
		t.Fatal("restart lost index", out)
	}
	if err = s.ConfigureOptimizer(OptimizerConfig{MinQueries: 3}); err != nil {
		t.Fatal(err)
	}
	if out := compareReadRoutes(t, s, p); out.ParquetFilesPruned != 0 || out.ParquetFiles != 1 {
		t.Fatal("pause didn't disable pruning", out)
	}
}

func TestOptimizerTenantIsolationAndAdmissionBounds(t *testing.T) {
	s := newStore(t)
	enableOptimizer(t, s)
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"v":"Linux"}`)
	archive(t, s, cfg)
	put(t, s, "other", "r", `{"v":"Windows"}`)
	archive(t, s, cfg)
	p := planCount(leaf(fieldsByPath(t, s, "t")[`$["v"]`], "eq", `"Windows"`))
	train(t, s, p)
	optimizePasses(t, s, 1)
	other := Plan{PlanVersion: 1, TenantID: "other", Where: leaf(fieldsByPath(t, s, "other")[`$["v"]`], "eq", `"Windows"`), Aggregate: &Aggregate{Op: "record_count"}}
	if out := compareReadRoutes(t, s, other); out.ParquetFilesPruned != 0 || *out.Count != 1 {
		t.Fatal("cross-tenant summary", out)
	}
	// Many fields in one successful plan cannot create unbounded telemetry.
	var data strings.Builder
	data.WriteString(`{`)
	for i := 0; i < 32; i++ {
		if i > 0 {
			data.WriteByte(',')
		}
		fmt.Fprintf(&data, `"f%d":"x"`, i)
	}
	data.WriteByte('}')
	put(t, s, "t", "wide", data.String())
	fields := fieldsByPath(t, s, "t")
	var clauses []*Predicate
	for i := 0; i < 32; i++ {
		clauses = append(clauses, leaf(fields[fmt.Sprintf(`$["f%d"]`, i)], "eq", `"x"`))
	}
	train(t, s, planCount(&Predicate{Or: clauses}))
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM query_workload WHERE tenant_id='t'`).Scan(&n); err != nil || n != 16 {
		t.Fatalf("tenant telemetry cap: %d %v", n, err)
	}
	// Cancellation must not publish a partly built index.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Optimize(ctx); err == nil {
		t.Fatal("cancelled optimization succeeded")
	}
}
