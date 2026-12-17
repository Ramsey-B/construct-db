package records

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestColdStartupProfileRebuild(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("minio=%t", remote), func(t *testing.T) {
			opts := OpenOptions{QueryReadMode: "parquet"}
			cfg := maintenanceConfig(t)
			if remote {
				if os.Getenv("TEST_S3_ENDPOINT") == "" {
					t.Skip("Compose supplies MinIO")
				}
				opts.S3 = &S3Config{Endpoint: os.Getenv("TEST_S3_ENDPOINT"), AccessKey: os.Getenv("TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("TEST_S3_SECRET_KEY"), Region: "us-east-1"}
				cfg.Destination = "s3://" + os.Getenv("TEST_S3_BUCKET") + "/cold-start-" + fmt.Sprintf("%x", randBytes())
			}
			path := filepath.Join(t.TempDir(), "catalog.duckdb")
			s, err := OpenWithOptions(context.Background(), path, opts)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 35; i++ {
				put(t, s, "t", fmt.Sprintf("r%02d", i), `{"items":[1,null,2],"n":0.123456789123456781}`)
			}
			archive(t, s, cfg)
			put(t, s, "t", "pending", `{"items":[3],"n":0.123456789123456782}`)
			before, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
			if err != nil {
				t.Fatal(err)
			}
			// Destroy derived numeric/cost projections and poison ONLY published
			// local copies. Pending data must still be rebuilt from the overlay.
			if _, err = s.db.Exec(`UPDATE heads SET data='null' WHERE record_id!='pending';
UPDATE revisions SET data=NULL WHERE flush_batch IS NOT NULL;
UPDATE record_profiles SET numbers=NULL,query_costs=NULL;`); err != nil {
				t.Fatal(err)
			}
			s.Close()
			for attempt := 0; attempt < 2; attempt++ {
				s, err = OpenWithOptions(context.Background(), path, opts)
				if err != nil {
					t.Fatal("startup must configure storage before rebuilding", err)
				}
				after, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatal("cold rebuild changed logical catalog", before, after, err)
				}
				p := numericPlan(t, s, `$["n"]`, "eq", "0.123456789123456781")
				countPlan(t, s, p, 35)
				f := fieldsByPath(t, s, "t")[`$["items"]`]
				p = planCount(nil)
				p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f.FieldID}
				v, err := s.ValidateQuery(context.Background(), p)
				if err != nil || v.EstimatedArrayElements != 106 {
					t.Fatal(v, err)
				}
				countPlan(t, s, p, 106)
				if err = s.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestColdStartupFailureAndRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	for i := 0; i < 32; i++ {
		put(t, s, "t", fmt.Sprintf("a%02d", i), `{"n":1}`)
	}
	archive(t, s, cfg)
	put(t, s, "t", "z", `{"n":2}`)
	file := archive(t, s, cfg)
	if _, err = s.db.Exec("UPDATE record_profiles SET numbers=NULL"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	archivePath := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(archivePath, archivePath+".hidden"); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWithOptions(context.Background(), path, OpenOptions{QueryReadMode: "parquet"})
	assertCode(t, err, "archive_unavailable")
	if s != nil {
		s.Close()
		t.Fatal("failed startup returned a usable store")
	}
	// The first page committed; the failed next page remains pending. Inspect
	// without invoking a heads-mode rebuild, then resume with the same routing.
	db, err := sql.Open("duckdb", path)
	if err != nil {
		t.Fatal(err)
	}
	var pending int
	err = db.QueryRow("SELECT count(*) FROM record_profiles WHERE numbers IS NULL").Scan(&pending)
	db.Close()
	if err != nil || pending != 1 {
		t.Fatal("startup did not preserve its committed page boundary", pending, err)
	}
	if err = os.Rename(archivePath+".hidden", archivePath); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWithOptions(context.Background(), path, OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal("restart could not resume rebuild", err)
	}
	defer s.Close()
	countPlan(t, s, numericPlan(t, s, `$["n"]`, "eq", "2"), 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = OpenWithOptions(ctx, filepath.Join(t.TempDir(), "canceled.duckdb"), OpenOptions{}); err == nil {
		t.Fatal("canceled startup succeeded")
	}
}

func TestColdArrayPreflightUnprunedScope(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprintf("truncated=%t", truncated), func(t *testing.T) {
			s := newStore(t)
			enableOptimizer(t, s)
			cfg := maintenanceConfig(t)
			scopedPut(t, s, "t", "a", "inventory", `{"os":"Linux","items":[1,2,3]}`)
			first := archive(t, s, cfg)
			scopedPut(t, s, "t", "b", "inventory", `{"os":"Windows","items":[4]}`)
			archive(t, s, cfg)
			for _, tenant := range []string{"t", "foreign"} {
				scopedPut(t, s, tenant, "outside", "ignored", `{"os":"Windows","items":[8,9,10]}`)
				ignored := archive(t, s, cfg)
				path := strings.TrimSuffix(ignored.Manifest, ".manifest.json") + ".parquet"
				if err := os.Rename(path, path+".hidden"); err != nil {
					t.Fatal(err)
				}
			}
			f := fieldsByPath(t, s, "t")
			p := planCount(leaf(f[`$["os"]`], "eq", `"Windows"`))
			p.Scope.Collections = []string{"inventory"}
			p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f[`$["items"]`].FieldID}
			train(t, s, p)
			optimizePasses(t, s, 2)
			if truncated {
				body, _ := json.Marshal(map[string]any{"items": []int{5, 6}, strings.Repeat("z", maxProfilePathBytes): true})
				if _, err := s.Write(context.Background(), "t", []Input{{RecordID: "truncated", Data: body, Metadata: json.RawMessage(`{"collection":"inventory"}`)}}, false, ""); err != nil {
					t.Fatal(err)
				}
			} else if _, err := s.db.Exec("UPDATE description_summary_state SET overflow=true"); err != nil {
				t.Fatal(err)
			}
			// Repeated array references count again even when the WHERE clause
			// means only one archived record contributes to the eventual result.
			p.Where = &Predicate{And: []*Predicate{p.Where, {ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: leaf(f[`$["items"][*]`], "is_null", "")}}}}
			// Use string-independent array predicate to avoid incomplete numeric safety.
			if err := s.SetQueryReadMode("heads"); err != nil {
				t.Fatal(err)
			}
			want, err := s.ValidateQuery(context.Background(), p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.db.Exec("UPDATE heads SET data='null' WHERE record_id IN ('a','b'); UPDATE revisions SET data=NULL WHERE flush_batch IS NOT NULL"); err != nil {
				t.Fatal(err)
			}
			if err = s.SetQueryReadMode("parquet"); err != nil {
				t.Fatal(err)
			}
			got, err := s.ValidateQuery(context.Background(), p)
			if err != nil || got.EstimatedArrayElements != want.EstimatedArrayElements || got.PreflightParquetFiles != 2 || got.ParquetFilesPruned != 1 || got.EstimatedPreflightBytes <= 0 {
				t.Fatal("pruning or local poison changed prefilter cost", got, want, err)
			}
			p.Limits.MaxScanBytes = got.EstimatedScanBytes
			if _, err = s.ValidateQuery(context.Background(), p); err != nil {
				t.Fatal("exact byte boundary rejected", err)
			}
			p.Limits.MaxScanBytes--
			_, err = s.ValidateQuery(context.Background(), p)
			assertCode(t, err, "budget_exceeded")
			p.Limits.MaxScanBytes = 0
			p.Limits.MaxArrayElements = got.EstimatedArrayElements - 1
			_, err = s.ValidateQuery(context.Background(), p)
			assertCode(t, err, "budget_exceeded")
			p.Limits.MaxArrayElements = got.EstimatedArrayElements
			countPlan(t, s, p, 0)
			// Even a proven-negative file is required for prefilter array costing.
			path := strings.TrimSuffix(first.Manifest, ".manifest.json") + ".parquet"
			if err = os.Rename(path, path+".hidden"); err != nil {
				t.Fatal(err)
			}
			_, err = s.ValidateQuery(context.Background(), p)
			assertCode(t, err, "archive_unavailable")
		})
	}
}

func TestColdArrayPreflightCurrentRevisionLifecycle(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	put(t, s, "t", "r", `{"items":[1,2,3]}`)
	put(t, s, "t", "r", `{"items":[4]}`)
	put(t, s, "t", "deleted", `{"items":[5,6]}`)
	if _, err := s.Write(ctx, "t", []Input{{RecordID: "deleted"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	file := archive(t, s, maintenanceConfig(t)) // History/current/tombstone share a file.
	if _, err := s.db.Exec("UPDATE description_summary_state SET overflow=true"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	check := func(want int64) {
		t.Helper()
		p := planCount(nil)
		p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: fieldsByPath(t, s, "t")[`$["items"]`].FieldID}
		v, err := s.ValidateQuery(ctx, p)
		if err != nil || v.EstimatedArrayElements != want {
			t.Fatal("fallback counted history or lost overlay", v, want, err)
		}
		countPlan(t, s, p, want)
	}
	check(1)
	put(t, s, "t", "r", `{"items":[]}`)
	// A pending replacement shadows its old archive, which is no longer needed.
	path := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	check(0)
	put(t, s, "t", "deleted", `{"items":[7,8]}`)
	check(2)
}
